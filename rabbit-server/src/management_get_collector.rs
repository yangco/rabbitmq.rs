//! Tiny one-shot actor that receives a `ChannelMessage::GetResponse` from a
//! queue actor and forwards it over a oneshot channel. Used only by the
//! management API's `POST /api/queues/:vhost/:name/get` endpoint, which needs a
//! programmatic basic.get without a real client channel.

use ractor::{Actor, ActorProcessingErr, ActorRef};
use tokio::sync::oneshot;

use crate::channel::ChannelMessage;
use crate::queue::GetResponse;

pub struct MgmtGetCollector {
    tx: std::sync::Mutex<Option<oneshot::Sender<GetResponse>>>,
}

impl MgmtGetCollector {
    pub async fn spawn(
        tx: oneshot::Sender<GetResponse>,
    ) -> Result<ActorRef<ChannelMessage>, Box<dyn std::error::Error + Send + Sync>> {
        let actor = MgmtGetCollector {
            tx: std::sync::Mutex::new(Some(tx)),
        };
        Ok(Actor::spawn(None, actor, ()).await?.0)
    }
}

impl Actor for MgmtGetCollector {
    type Msg = ChannelMessage;
    type State = ();
    type Arguments = ();

    async fn pre_start(
        &self,
        _myself: ActorRef<Self::Msg>,
        _args: (),
    ) -> Result<Self::State, ActorProcessingErr> {
        Ok(())
    }

    async fn handle(
        &self,
        myself: ActorRef<Self::Msg>,
        msg: Self::Msg,
        _state: &mut Self::State,
    ) -> Result<(), ActorProcessingErr> {
        if let ChannelMessage::GetResponse(gr) = msg {
            if let Some(tx) = self.tx.lock().unwrap().take() {
                let _ = tx.send(gr);
            }
            myself.stop(None);
        }
        Ok(())
    }
}
