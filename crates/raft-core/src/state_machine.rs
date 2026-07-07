pub mod run;
pub mod transitions;

use std::{
    cell::{Ref, RefCell, RefMut},
    rc::Rc,
};

use raft_models::{
    RaftMessage,
    common::LogEntry,
    rpc::{self, AppendEntriesRequest, AppendEntriesResponse, RequestVoteResponse},
    state,
};

use crate::{
    cluster::member::ClusterMemberId,
    events::{AppendEntries, Event, RequestVote, VoteResult},
    states::{Candidate, Follower, Leader, RaftSharedState},
};

pub struct Raft<T> {
    pub shared_state: Rc<RefCell<RaftSharedState>>,
    pub node: T,

    to_server: std::sync::mpsc::Sender<Event>,
    from_server: std::sync::mpsc::Receiver<Event>,
}

impl<T> Raft<T> {
    pub fn current_term(&self) -> u64 {
        self.shared_state.borrow().server_state.current_term
    }
    pub fn voted_for(&self) -> u64 {
        self.shared_state.borrow().server_state.voted_for
    }
    pub fn commit_index(&self) -> u64 {
        self.shared_state.borrow().server_state.commit_index
    }
    pub fn last_applied(&self) -> u64 {
        self.shared_state.borrow().server_state.last_applied
    }
    pub fn my_id(&self) -> ClusterMemberId {
        self.shared_state.borrow().cluster_config.my_id
    }
    pub fn replication_factor(&self) -> u64 {
        self.shared_state.borrow().cluster_config.quorum_size
    }
    pub fn logs(&self) -> Ref<'_, [LogEntry]> {
        Ref::map(self.shared_state.borrow(), |v| {
            v.server_state.log.as_slice()
        })
    }
    pub fn logs_mut(&mut self) -> RefMut<'_, Vec<LogEntry>> {
        RefMut::map(self.shared_state.borrow_mut(), |v| {
            v.server_state.log.as_mut()
        })
    }

    pub fn set_current_term(&mut self, term: u64) {
        self.shared_state.borrow_mut().server_state.current_term = term;
    }
    pub fn set_voted_for(&mut self, voted_for: u64) {
        self.shared_state.borrow_mut().server_state.voted_for = voted_for;
    }
    pub fn increment_term(&mut self) -> u64 {
        self.shared_state.borrow_mut().server_state.current_term += 1;
        self.shared_state.borrow().server_state.current_term
    }
    pub fn set_commit_index(&mut self, commit_index: u64) {
        self.shared_state.borrow_mut().server_state.commit_index = commit_index;
    }

    pub fn send(&self, event: Event) -> Result<(), std::sync::mpsc::SendError<Event>> {
        self.to_server.send(event)
    }
    pub fn receive(&self) -> Result<Event, std::sync::mpsc::RecvError> {
        self.from_server.recv()
    }
    pub fn try_receive(&self) -> Result<Event, std::sync::mpsc::TryRecvError> {
        self.from_server.try_recv()
    }
    pub fn stale_term(&mut self, req: &impl RaftMessage) -> bool {
        let term = req.term();
        if term >= self.current_term() {
            self.set_current_term(term);
            return true;
        }
        false
    }

    pub fn append_entries(&mut self, req: AppendEntriesRequest) -> AppendEntriesResponse {
        let AppendEntriesRequest {
            term,
            leader_id: _,
            prev_log_index,
            prev_log_term,
            mut entries,
            leader_commit_index,
        } = req;

        let current_term = self.current_term();
        let (prev_entry_idx, prev_entry_term, mut last_log_index) = {
            let logs = self.logs();
            let position = logs.iter().rev().position(|e| e.index == prev_log_index);
            (
                position,
                position.map(|p| logs[p].term),
                logs.last().map(|l| l.index).unwrap_or(0),
            )
        };

        if term < self.current_term()
            || prev_entry_term.is_none()
            || prev_entry_term.unwrap() != prev_log_term
        {
            return rpc::AppendEntriesResponse {
                term: self.current_term(),
                success: false,
            };
        }

        if let Some(n_entry) = entries.iter().next() {
            let st_idx = prev_entry_idx.unwrap() + 1;
            let log_index = n_entry.index;
            let log_term = n_entry.term;

            last_log_index = entries.last().map(|l| l.index).unwrap();
            let mut logs = self.logs_mut();
            if st_idx < logs.len() {
                assert!(log_index == logs[st_idx].index);

                let logs_len = logs.len();
                if log_term != logs[st_idx].term {
                    for _ in st_idx..logs.len() {
                        logs.remove(logs_len - 1);
                    }
                }
            }
            logs.append(entries.as_mut());
        }

        if leader_commit_index > self.commit_index() {
            self.set_commit_index(std::cmp::min(leader_commit_index, last_log_index));
        }

        rpc::AppendEntriesResponse {
            term: current_term,
            success: true,
        }
    }
}

impl Raft<Follower> {
    pub fn reset_election_timer(&mut self) {
        self.node.reset_election_timer();
    }

    pub fn election_timed_out(&self) -> bool {
        self.node.election_timed_out()
    }

    pub fn grant_vote(&mut self, req: rpc::RequestVoteRequest) -> RequestVoteResponse {
        let voted_for = self.voted_for();
        let voter_term = self.current_term();
        let voter_index = self.last_applied();

        let vote_granted = if voter_term > req.term {
            false
        } else if voter_term == req.term {
            voted_for == 0 && voter_index >= req.last_log_index
        } else {
            true
        };
        if vote_granted {
            self.set_voted_for(req.candidate_id);
        }
        rpc::RequestVoteResponse {
            term: voter_term,
            vote_granted,
        }
    }

    pub fn receive_heartbeat(&mut self, _req: &rpc::AppendEntriesRequest) {
        self.reset_election_timer();
    }
}

impl Raft<Candidate> {
    pub fn votes_granted(&self) -> u64 {
        self.node.votes_granted()
    }
    pub fn max_term_seen(&self) -> u64 {
        self.node.max_term_seen()
    }

    pub fn increment_votes(&mut self) {
        self.node.increment_votes();
    }
    pub fn set_max_term_seen(&mut self, term: u64) {
        self.node.set_max_term_seen(term);
    }
    pub fn reset_election_timer(&mut self) {
        self.node.reset_election_timer();
    }

    pub fn election_timed_out(&self) -> bool {
        self.node.election_timed_out()
    }
    pub fn has_quorum(&self) -> bool {
        let votes_received = self.votes_granted();
        let quorum_size = self.shared_state.borrow().cluster_config.quorum_size;
        votes_received >= quorum_size
    }
    pub fn request_votes(&self) -> Result<(), String> {
        let request_vote_payload = {
            let ctx = self.shared_state.borrow();
            let (last_log_index, last_log_term) = ctx
                .server_state
                .log
                .last()
                .map(|l| (l.index, l.term))
                .unwrap_or((0, ctx.server_state.current_term));

            rpc::RequestVoteRequest {
                term: ctx.server_state.current_term,
                candidate_id: ctx.cluster_config.my_id,
                last_log_index,
                last_log_term,
            }
        };
        self.send(Event::RequestVote(RequestVote {
            req: request_vote_payload,
        }))
        .map_err(|_| format!("Failed to send RequestVote event to server"))
    }

    pub fn receive_heartbeat(&mut self, _req: &rpc::AppendEntriesRequest) {
        self.reset_election_timer();
    }
}

impl Raft<Leader> {
    // need much more fine-grained
    pub fn get_leader_state<'a>(&'a self) -> &'a state::LeaderState {
        self.node.get_state()
    }
    pub fn get_leader_state_mut<'a>(&'a mut self) -> &'a mut state::LeaderState {
        self.node.get_state_mut()
    }
    pub fn send_heartbeat(&self) -> Result<(), String> {
        let request_payload = {
            let ctx = self.shared_state.borrow();
            let (last_log_index, last_log_term) = ctx
                .server_state
                .log
                .last()
                .map(|l| (l.index, l.term))
                .unwrap_or((0, ctx.server_state.current_term));
            AppendEntriesRequest {
                term: self.current_term(),
                leader_id: self.my_id(),
                prev_log_index: last_log_index,
                prev_log_term: last_log_term,
                entries: vec![],
                leader_commit_index: self.commit_index(),
            }
        };
        self.send(Event::AppendEntries(AppendEntries {
            req: request_payload,
        }))
        .map_err(|_| format!("Failed to send heartbeat message"))
    }
}

pub fn raft_init(
    path: &str,
    to_server: std::sync::mpsc::Sender<Event>,
    from_server: std::sync::mpsc::Receiver<Event>,
) -> Result<Raft<Follower>, String> {
    let raft_ss = Rc::new(RefCell::new(RaftSharedState::from_persisted_state(path)?));
    Ok(Raft {
        shared_state: raft_ss,
        node: Follower::new(),
        to_server,
        from_server,
    })
}
