use crate::{
    events::{AppendEntries, AppendResult, RequestVote, Tick, VoteResult},
    state_machine::{
        Raft,
        transitions::{RaftNode, Transition},
    },
    states::{Candidate, Follower},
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
            let follower = Raft::<Follower>::from(raft);
            return Transition::To(RaftNode::Follower(follower));
        }

    }
}

// _____________ Handle impls for Leader ____________________
//

impl Handle<AppendEntries> for Raft<Leader> {
    fn handle(mut self, event: AppendEntries) -> Transition {}
}

impl Handle<RequestVote> for Raft<Leader> {
    fn handle(mut self, event: RequestVote) -> Transition {}
}
