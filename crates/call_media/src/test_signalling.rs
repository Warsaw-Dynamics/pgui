//! The debug-only HTTP signalling of the idp's media server (`/_test/media`, `src/web/media_test.rs` in the idp) until
//! the call socket of IDP-254 exists: a join is a POST that names the participant (handed on as a `joined` frame),
//! client frames are POSTed one by one (a refusal answer becomes an `error` frame, as on the socket), and server
//! frames are long-polled in batches. It has no join tokens, waiting room, ICE servers or resume secrets.

use std::cell::RefCell;
use std::collections::VecDeque;
use std::rc::Rc;
use std::sync::Arc;

use anyhow::{Context as _, Result, anyhow, bail};
use futures::future::LocalBoxFuture;
use futures::{AsyncReadExt as _, FutureExt as _};
use http_client::{AsyncBody, HttpClient, Method, Request, StatusCode};
use serde::Deserialize;

use crate::signalling::{Admission, ClientFrame, Joined, ParticipantId, ServerFrame, Signalling};

#[derive(Default)]
struct State {
    participant: Option<ParticipantId>,
    waiting: VecDeque<ServerFrame>,
}

#[derive(Clone)]
pub struct TestSignalling {
    http: Arc<dyn HttpClient>,
    base_url: String,
    call: String,
    state: Rc<RefCell<State>>,
}

#[derive(Deserialize)]
struct JoinAnswer {
    participant: ParticipantId,
}

impl TestSignalling {
    pub fn new(
        http: Arc<dyn HttpClient>,
        base_url: impl Into<String>,
        call: impl Into<String>,
    ) -> TestSignalling {
        TestSignalling {
            http,
            base_url: base_url.into().trim_end_matches('/').to_string(),
            call: call.into(),
            state: Rc::default(),
        }
    }

    fn frames_url(&self) -> Result<String> {
        let state = self.state.borrow();
        let participant = state
            .participant
            .as_ref()
            .context("The test signalling has not joined the call yet")?;
        Ok(format!(
            "{}/_test/media/calls/{}/participants/{}/frames",
            self.base_url, self.call, participant
        ))
    }
}

impl Signalling for TestSignalling {
    fn open(&self, admission: Admission) -> LocalBoxFuture<'static, Result<()>> {
        let this = self.clone();
        async move {
            if let Admission::Resume { .. } = admission {
                bail!(
                    "The test signalling of the media server cannot resume a call; join it again"
                );
            }
            let url = format!("{}/_test/media/calls/{}/join", this.base_url, this.call);
            let body = successful(post(&this.http, &url, b"{}".to_vec()).await?, &url)?;
            let answer: JoinAnswer = serde_json::from_slice(&body)
                .context("The media server's answer to a test join is not the expected JSON")?;
            let mut state = this.state.borrow_mut();
            state.participant = Some(answer.participant.clone());
            state.waiting.push_back(ServerFrame::Joined(Joined {
                participant: answer.participant,
                role: None,
                resume: None,
                ice_servers: Vec::new(),
                participants: Vec::new(),
            }));
            Ok(())
        }
        .boxed_local()
    }

    fn send(&self, frame: ClientFrame) -> LocalBoxFuture<'static, Result<()>> {
        let this = self.clone();
        async move {
            let body = serde_json::to_vec(&frame)
                .context("A client frame could not be written as JSON")?;
            let url = this.frames_url()?;
            let answer = post(&this.http, &url, body).await?;
            if let Some(refusal) = refusal(&answer) {
                this.state.borrow_mut().waiting.push_back(refusal);
                return Ok(());
            }
            successful(answer, &url)?;
            Ok(())
        }
        .boxed_local()
    }

    fn next_frame(&self) -> LocalBoxFuture<'static, Result<Option<ServerFrame>>> {
        let this = self.clone();
        async move {
            loop {
                if let Some(frame) = this.state.borrow_mut().waiting.pop_front() {
                    return Ok(Some(frame));
                }
                let url = this.frames_url()?;
                let batch = successful(get(&this.http, &url).await?, &url)?;
                let frames: Vec<ServerFrame> = serde_json::from_slice(&batch).context(
                    "The media server's test frames are not a JSON array of server frames",
                )?;
                this.state.borrow_mut().waiting.extend(frames);
            }
        }
        .boxed_local()
    }
}

struct Answer {
    status: StatusCode,
    body: Vec<u8>,
}

fn refusal(answer: &Answer) -> Option<ServerFrame> {
    if !answer.status.is_client_error() {
        return None;
    }
    match serde_json::from_slice(&answer.body) {
        Ok(frame @ ServerFrame::Error { .. }) => Some(frame),
        _ => None,
    }
}

fn successful(answer: Answer, url: &str) -> Result<Vec<u8>> {
    if answer.status.is_success() {
        return Ok(answer.body);
    }
    Err(anyhow!(
        "The media server answered {} to {url}: {}",
        answer.status,
        String::from_utf8_lossy(&answer.body)
    ))
}

async fn post(http: &Arc<dyn HttpClient>, url: &str, body: Vec<u8>) -> Result<Answer> {
    let request = Request::builder()
        .method(Method::POST)
        .uri(url)
        .header("Content-Type", "application/json")
        .body(AsyncBody::from(body))
        .with_context(|| format!("The request to {url} could not be built"))?;
    exchange(http, request, url).await
}

async fn get(http: &Arc<dyn HttpClient>, url: &str) -> Result<Answer> {
    let request = Request::builder()
        .method(Method::GET)
        .uri(url)
        .body(AsyncBody::empty())
        .with_context(|| format!("The request to {url} could not be built"))?;
    exchange(http, request, url).await
}

async fn exchange(
    http: &Arc<dyn HttpClient>,
    request: Request<AsyncBody>,
    url: &str,
) -> Result<Answer> {
    let mut response = http
        .send(request)
        .await
        .with_context(|| format!("The media server at {url} did not answer"))?;
    let mut body = Vec::new();
    response
        .body_mut()
        .read_to_end(&mut body)
        .await
        .with_context(|| format!("The answer of the media server at {url} could not be read"))?;
    Ok(Answer {
        status: response.status(),
        body,
    })
}
