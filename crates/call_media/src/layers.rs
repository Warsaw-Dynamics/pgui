//! Which simulcast layer each participant's camera is wanted at, from the tiles the app shows: a tile asks for the
//! smallest layer that still fills it on screen (heights of 180, 360 and 720 pixels), the largest tile of a
//! participant decides, and a participant without a visible tile asks for no video at all.

use std::collections::BTreeMap;

use crate::signalling::{ParticipantId, Quality};

const LOW_HEIGHT: f32 = 180.0;
const MEDIUM_HEIGHT: f32 = 360.0;

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct TileSize {
    pub device_width: f32,
    pub device_height: f32,
}

pub fn quality_for_tile(size: TileSize) -> Quality {
    let height = size.device_height.min(size.device_width * 9.0 / 16.0);
    if height <= 0.0 {
        Quality::Off
    } else if height <= LOW_HEIGHT * 1.25 {
        Quality::Low
    } else if height <= MEDIUM_HEIGHT * 1.25 {
        Quality::Medium
    } else {
        Quality::High
    }
}

pub fn wanted_layers<'a>(
    participants: impl IntoIterator<Item = &'a ParticipantId>,
    visible_tiles: impl IntoIterator<Item = (&'a ParticipantId, TileSize)>,
) -> BTreeMap<ParticipantId, Quality> {
    let mut layers: BTreeMap<ParticipantId, Quality> = participants
        .into_iter()
        .map(|participant| (participant.clone(), Quality::Off))
        .collect();
    for (participant, size) in visible_tiles {
        let quality = quality_for_tile(size);
        let wanted = layers.entry(participant.clone()).or_insert(Quality::Off);
        *wanted = (*wanted).max(quality);
    }
    layers
}

#[cfg(test)]
mod tests {
    use super::*;
    use pretty_assertions::assert_eq;

    fn participant(id: &str) -> ParticipantId {
        ParticipantId(id.into())
    }

    fn tile(device_width: f32, device_height: f32) -> TileSize {
        TileSize {
            device_width,
            device_height,
        }
    }

    #[test]
    fn should_ask_for_the_smallest_layer_that_fills_a_tile() {
        // given
        let tiles = [
            tile(320.0, 180.0),
            tile(640.0, 360.0),
            tile(1280.0, 720.0),
            tile(0.0, 0.0),
        ];

        // when
        let qualities: Vec<Quality> = tiles.into_iter().map(quality_for_tile).collect();

        // then
        assert_eq!(
            qualities,
            vec![Quality::Low, Quality::Medium, Quality::High, Quality::Off]
        );
    }

    #[test]
    fn should_judge_a_tall_narrow_tile_by_the_height_its_width_shows() {
        // given
        let narrow = tile(320.0, 900.0);

        // when
        let quality = quality_for_tile(narrow);

        // then
        assert_eq!(quality, Quality::Low);
    }

    #[test]
    fn should_turn_off_participants_without_a_visible_tile_and_take_the_largest_tile_of_the_rest() {
        // given
        let (shown, hidden) = (participant("p_1"), participant("p_2"));
        let everyone = [shown.clone(), hidden.clone()];

        // when
        let layers = wanted_layers(
            &everyone,
            [(&shown, tile(320.0, 180.0)), (&shown, tile(1280.0, 720.0))],
        );

        // then
        assert_eq!(
            layers,
            BTreeMap::from([(shown, Quality::High), (hidden, Quality::Off)])
        );
    }
}
