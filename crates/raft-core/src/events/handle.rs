use raft_models::rpc::{AppendEntriesResponse, RequestVoteResponse};

use crate::{
    events::{AppendEntries, AppendResult, ClientRequest, Event, RequestVote, Tick, VoteResult},
    state_machine::{
        Raft,
        transitions::{RaftNode, Transition},
    },
    states::{Candidate, Follower, Leader},
};

trait Handle<E> {
    fn handle(self, event: E) -> Transition;
}

// _____________ Handle impls for Follower ____________________
//

impl Handle<Tick> for Raft<Follower> {
    fn handle(self, _: Tick) -> Transition {
        if self.election_timed_out() {
            let candidate = Raft::<Candidate>::from(self);
            candidate.request_votes();
            Transition::To(RaftNode::Candidate(candidate))
        } else {
            Transition::To(RaftNode::Follower(self))
        }
    }
}

impl Handle<RequestVote> for Raft<Follower> {
    fn handle(mut self, r: RequestVote) -> Transition {
        let req = r.req;
        self.stale_term(&req);
        let vote_result = self.grant_vote(req);

        match self.send(Event::VoteResult(VoteResult {
            from: self.my_id(),
            response: vote_result,
        })) {
            Ok(_) => Transition::To(RaftNode::Follower(self)),
            Err(_) => {
                // TODO: add a connection error type
                // re-establish channels between server and core
                // or restart the server completely
                Transition::Shutdown("Failed to send VoteResult event to server".to_string())
            }
        }
    }
}

impl Handle<AppendEntries> for Raft<Follower> {
    fn handle(mut self, event: AppendEntries) -> Transition {
        let req = event.req;
        self.receive_heartbeat(&req);

        let append_result = self.append_entries(req);
        match self.send(Event::AppendResult(AppendResult {
            from: self.my_id(),
            response: append_result,
        })) {
            Ok(_) => Transition::To(RaftNode::Follower(self)),
            Err(_) => {
                // re-establish channels between server and core
                // or restart the server completely
                Transition::Shutdown("failed to send append result".to_string())
            }
        }
    }
}

impl Handle<AppendResult> for Raft<Follower> {
    fn handle(self, _: AppendResult) -> Transition {
        Transition::To(RaftNode::Follower(self))
    }
}

impl Handle<VoteResult> for Raft<Follower> {
    fn handle(self, _: VoteResult) -> Transition {
        Transition::To(RaftNode::Follower(self))
    }
}

// _____________ Handle impls for Candidate ____________________
//

impl Handle<Tick> for Raft<Candidate> {
    fn handle(mut self, _: Tick) -> Transition {
        if self.election_timed_out() {
            let term = self.increment_term();
            self.reset_election_timer();
            self.increment_votes();
            self.set_max_term_seen(term);

            self.request_votes();
        }
        Transition::To(RaftNode::Candidate(self))
    }
}

impl Handle<AppendEntries> for Raft<Candidate> {
    fn handle(mut self, event: AppendEntries) -> Transition {
        if self.stale_term(&event.req) {
            let f = Raft::<Follower>::from(self);
            return f.handle(event);
        }

        match self.send(Event::AppendResult(AppendResult {
            from: self.my_id(),
            response: AppendEntriesResponse {
                term: self.current_term(),
                success: false,
            },
        })) {
            Ok(_) => Transition::To(RaftNode::Candidate(self)),
            Err(_) => {
                // re-establish channels between server and core
                // or restart the server completely
                Transition::Shutdown("failed to send append result".to_string())
            }
        }
    }
}

impl Handle<RequestVote> for Raft<Candidate> {
    fn handle(mut self, event: RequestVote) -> Transition {
        if self.stale_term(&event.req) {
            let f = Raft::<Follower>::from(self);
            return f.handle(event);
        }

        match self.send(Event::VoteResult(VoteResult {
            from: self.my_id(),
            response: RequestVoteResponse {
                term: self.current_term(),
                vote_granted: false,
            },
        })) {
            Ok(_) => Transition::To(RaftNode::Candidate(self)),
            Err(_) => {
                // re-establish channels between server and core
                // or restart the server completely
                Transition::Shutdown("failed to send append result".to_string())
            }
        }
    }
}

impl Handle<VoteResult> for Raft<Candidate> {
    fn handle(mut self, event: VoteResult) -> Transition {
        let VoteResult { from: _, response } = event;
        if self.stale_term(&response) {
            // how the hell this happened
            let follower = Raft::<Follower>::from(self);
            return Transition::To(RaftNode::Follower(follower));
        }

        let RequestVoteResponse { term, vote_granted } = response;
        if term > self.current_term() {
            panic!("HOW THE HELL DID WE GET A VOTE FROM A TERM THAT'S HIGHER THAN OURS?")
        }

        // term == self.current_term() is implied by the check above
        if vote_granted {
            self.increment_votes();
            if self.has_quorum() {
                return Transition::To(RaftNode::Leader(Raft::<Leader>::from(self)));
            }
        }

        Transition::To(RaftNode::Candidate(self))
    }
}

impl Handle<AppendResult> for Raft<Candidate> {
    fn handle(self, _: AppendResult) -> Transition {
        Transition::To(self.into())
    }
}

// _____________ Handle impls for Leader ____________________
//

impl Handle<Tick> for Raft<Leader> {
    fn handle(self, _: Tick) -> Transition {
        match self.send_heartbeat() {
            Ok(_) => Transition::To(self.into()),
            Err(err) => Transition::Shutdown(err),
        }
    }
}

impl Handle<AppendEntries> for Raft<Leader> {
    fn handle(mut self, event: AppendEntries) -> Transition {
        if self.stale_term(&event.req) {
            let f = Raft::<Follower>::from(self);
            return f.handle(event);
        }

        match self.send(Event::AppendResult(AppendResult {
            from: self.my_id(),
            response: AppendEntriesResponse {
                term: self.current_term(),
                success: false,
            },
        })) {
            Ok(_) => Transition::To(RaftNode::Leader(self)),
            Err(_) => {
                // re-establish channels between server and core
                // or restart the server completely
                Transition::Shutdown("failed to send append result".to_string())
            }
        }
    }
}

impl Handle<RequestVote> for Raft<Leader> {
    fn handle(mut self, event: RequestVote) -> Transition {
        if self.stale_term(&event.req) {
            let f = Raft::<Follower>::from(self);
            return f.handle(event);
        }

        match self.send(Event::VoteResult(VoteResult {
            from: self.my_id(),
            response: RequestVoteResponse {
                term: self.current_term(),
                vote_granted: false,
            },
        })) {
            Ok(_) => Transition::To(RaftNode::Leader(self)),
            Err(_) => {
                // re-establish channels between server and core
                // or restart the server completely
                Transition::Shutdown("failed to send append result".to_string())
            }
        }
    }
}

impl Handle<VoteResult> for Raft<Leader> {
    fn handle(self, _: VoteResult) -> Transition {
        Transition::To(self.into())
    }
}

impl Handle<AppendResult> for Raft<Leader> {
    fn handle(self, event: AppendResult) -> Transition {
        todo!()
    }
}

impl Handle<ClientRequest> for Raft<Leader> {
    fn handle(self, event: ClientRequest) -> Transition {
        todo!()
    }
}
