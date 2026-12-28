use basis_protocol::messages::{
    CameraPipPositionMessage, CameraPipStateMessage, ClientCameraPipPositionMessage,
    ClientCameraPipStateMessage,
};
use parking_lot::RwLock;
use std::{collections::HashMap, sync::Arc, time::Instant};

#[derive(Debug, Clone)]
pub struct PipCameraState {
    pub state: CameraPipStateMessage,
    pub has_new_data: bool,
    pub last_sent_times: HashMap<u16, Instant>,
}

#[derive(Debug, Clone, Default)]
pub struct PipState {
    states: Arc<RwLock<HashMap<u16, PipCameraState>>>,
}

impl PipState {
    pub fn state_change(
        &self,
        player_id: u16,
        message: ClientCameraPipStateMessage,
    ) -> CameraPipStateMessage {
        let state = CameraPipStateMessage {
            player_id,
            is_active: message.is_active,
            position_x: message.position_x,
            position_y: message.position_y,
            position_z: message.position_z,
            rotation_x: message.rotation_x,
            rotation_y: message.rotation_y,
            rotation_z: message.rotation_z,
            rotation_w: message.rotation_w,
        };
        if message.is_active {
            self.states.write().insert(
                player_id,
                PipCameraState {
                    state: state.clone(),
                    has_new_data: true,
                    last_sent_times: HashMap::new(),
                },
            );
        } else if let Some(existing) = self.states.write().get_mut(&player_id) {
            existing.state.is_active = false;
            existing.has_new_data = false;
            existing.last_sent_times.clear();
        }
        state
    }

    pub fn position_update(
        &self,
        player_id: u16,
        message: ClientCameraPipPositionMessage,
    ) -> Option<CameraPipPositionMessage> {
        let mut states = self.states.write();
        let state = states.get_mut(&player_id)?;
        if !state.state.is_active {
            return None;
        }
        state.state.position_x = message.position_x;
        state.state.position_y = message.position_y;
        state.state.position_z = message.position_z;
        state.state.rotation_x = message.rotation_x;
        state.state.rotation_y = message.rotation_y;
        state.state.rotation_z = message.rotation_z;
        state.state.rotation_w = message.rotation_w;
        state.has_new_data = true;
        Some(CameraPipPositionMessage {
            player_id,
            position_x: message.position_x,
            position_y: message.position_y,
            position_z: message.position_z,
            rotation_x: message.rotation_x,
            rotation_y: message.rotation_y,
            rotation_z: message.rotation_z,
            rotation_w: message.rotation_w,
        })
    }

    pub fn remove_player(&self, player_id: u16) -> Option<CameraPipStateMessage> {
        self.states.write().remove(&player_id).and_then(|state| {
            state.state.is_active.then_some(CameraPipStateMessage {
                is_active: false,
                ..state.state
            })
        })
    }

    pub fn all_active(&self) -> Vec<CameraPipStateMessage> {
        self.states
            .read()
            .values()
            .filter_map(|state| state.state.is_active.then_some(state.state.clone()))
            .collect()
    }

    pub fn reset(&self) {
        self.states.write().clear();
    }
}
