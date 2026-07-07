use raft_models::rpc::RequestVoteResponse;

use crate::{
    events::{AppendEntries, AppendResult, ClientRequest, RequestVote, Tick, VoteResult},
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
            match candidate.request_votes() {
                Ok(_) => Transition::To(RaftNode::Candidate(candidate)),
                Err(err) => Transition::Shutdown(err),
            }
        } else {
            Transition::To(RaftNode::Follower(self))
        }
    }
}

impl Handle<RequestVote> for Raft<Follower> {
    fn handle(mut self, r: RequestVote) -> Transition {
        let req = r.req;
        self.stale_term(&req);
        match self.grant_vote(req) {
            Ok(_) => Transition::To(RaftNode::Follower(self)),
            Err(e) => {
                // TODO: add a connection error type
                // re-establish channels between server and core
                // or restart the server completely
                Transition::Shutdown(e)
            }
        }
    }
}

impl Handle<AppendEntries> for Raft<Follower> {
    fn handle(mut self, event: AppendEntries) -> Transition {
        let req = event.req;
        self.stale_term(&req);
        self.receive_heartbeat(&req);

        // handle append entries
        // both heartbeat and actual entries

        Transition::To(RaftNode::Follower(self))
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

impl Handle<ClientRequest> for Raft<Follower> {
    fn handle(self, event: ClientRequest) -> Transition {
        // let the client know about the leader node
        todo!()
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

            if let Err(err) = self.request_votes() {
                return Transition::Shutdown(err);
            }
        }
        Transition::To(RaftNode::Candidate(self))
    }
}

impl Handle<AppendEntries> for Raft<Candidate> {
    fn handle(mut self, event: AppendEntries) -> Transition {
        let req = event.req;
        if self.stale_term(&req) {
            let follower = Raft::<Follower>::from(self);
            // TODO: handle append entries
            return Transition::To(RaftNode::Follower(follower));
        } else {
            Transition::To(RaftNode::Candidate(self))
        }
    }
}

impl Handle<RequestVote> for Raft<Candidate> {
    fn handle(mut self, event: RequestVote) -> Transition {
        let req = event.req;
        if self.stale_term(&req) {
            let mut follower = Raft::<Follower>::from(self);
            match follower.grant_vote(req) {
                Ok(_) => Transition::To(RaftNode::Follower(follower)),
                Err(e) => {
                    // TODO: add a connection error type
                    // re-establish channels between server and core
                    // or restart the server completely
                    Transition::Shutdown(e)
                }
            }
        } else {
            Transition::To(RaftNode::Candidate(self))
        }
    }
}

impl Handle<VoteResult> for Raft<Candidate> {
    fn handle(mut self, event: VoteResult) -> Transition {
        let VoteResult { from: _, response } = event;
        if self.stale_term(&response) {
            let follower = Raft::<Follower>::from(self);
            return Transition::To(RaftNode::Follower(follower));
        }

        let RequestVoteResponse { term, vote_granted } = response;
        if term > self.current_term() {
            panic!("HOW THE HELL DID WE GET A VOTE FROM A TERM THAT'S HIGHER THAN OURS?")
        }

        if vote_granted && term == self.current_term() {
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
        Transition::To(RaftNode::Candidate(self))
    }
}

impl Handle<ClientRequest> for Raft<Candidate> {
    fn handle(self, event: ClientRequest) -> Transition {
        // ingore the client request
        todo!()
    }
}

// _____________ Handle impls for Leader ____________________
//

impl Handle<Tick> for Raft<Leader> {
    fn handle(self, _: Tick) -> Transition {
        match self.send_heartbeat() {
            Ok(_) => Transition::To(RaftNode::Leader(self)),
            Err(err) => Transition::Shutdown(err),
        }
    }
}

impl Handle<AppendEntries> for Raft<Leader> {
    fn handle(mut self, event: AppendEntries) -> Transition {
        let req = event.req;
        if self.stale_term(&req) {
            let follower = Raft::<Follower>::from(self);
            // TODO: handle append entries
            Transition::To(RaftNode::Follower(follower))
        } else {
            Transition::To(RaftNode::Leader(self))
        }
    }
}

impl Handle<RequestVote> for Raft<Leader> {
    fn handle(mut self, event: RequestVote) -> Transition {
        let req = event.req;
        if self.stale_term(&req) {
            let mut follower = Raft::<Follower>::from(self);
            match follower.grant_vote(req) {
                Ok(_) => Transition::To(RaftNode::Follower(follower)),
                Err(e) => {
                    // TODO: add a connection error type
                    // re-establish channels between server and core
                    // or restart the server completely
                    Transition::Shutdown(e)
                }
            }
        } else {
            Transition::To(RaftNode::Leader(self))
        }
    }
}

impl Handle<AppendResult> for Raft<Leader> {
    fn handle(self, event: AppendResult) -> Transition {
        // maybe we will have to commiting and all
        todo!()
    }
}

impl Handle<VoteResult> for Raft<Leader> {
    fn handle(self, _: VoteResult) -> Transition {
        Transition::To(RaftNode::Leader(self))
    }
}

impl Handle<ClientRequest> for Raft<Leader> {
    fn handle(self, event: ClientRequest) -> Transition {
        // maybe we will have to commiting and all
        todo!()
    }
}
