use std::{sync::mpsc::{TryRecvError, channel}, thread};

use raft_core::{
    events::{AppendEntries, Event, Tick, handle::Handle},
    state_machine::{
        raft_init,
        transitions::{RaftNode, Transition},
    },
};
use raft_server::service::RaftServer;

#[tokio::main]
async fn main() {
    let (to_core, from_server) = channel::<Event>();
    let (to_server, from_core) = channel::<Event>();

    let core_t = thread::spawn({
        let mut raft = RaftNode::Follower(raft_init("state.bin", to_server, from_server).unwrap());
        loop {
            let t = match raft.handle(Tick) {
                Transition::To(n) => raft = n,
                Transition::Shutdown(err) => {
                    // re-establish channels between server and core
                    // or restart the server completely
                }
            };
            let t = match raft.try_recv() {
                Err(TryRecvError::Disconnected) => {
                    return Transition::Shutdown("disconnected".to_string());
                }
                Err(TryRecvError::Empty) => {
                    continue;
                }
                Ok(Event::AppendEntries(e)) => raft.handle(e),
                Ok(Event::RequestVote(e)) => raft.handle(e),
                Ok(Event::AppendResult(e)) => raft.handle(e),
                Ok(Event::VoteResult(e)) => raft.handle(e),
                Ok(Event::ClientRequest(e)) => raft.handle(e),
                Ok(Event::Tick(e)) => continue,
            };
        }
    });

    let server_t = tokio::spawn(async move {
        let server = RaftServer::new(to_core, from_core);
    });

    tokio::pin!(core_t);
    tokio::select! {
        _ = core_t => {
        },
        _ = server_t => {
        },
    }
}
