package io.velokv.raft;

import io.velokv.raft.message.RaftMessages.RequestVoteRequest;
import io.velokv.raft.message.RaftMessages.RequestVoteResponse;
import java.util.HashSet;
import java.util.Set;

// Leader election (Raft paper section 5.2 and 5.4.1, thesis section 9.6 for pre-vote).
//
// Safety rule: a node grants at most one vote per term (votedFor is persisted before replying),
// and only to a candidate whose log is at least as up to date as its own. So at most one leader
// can win a term, and a winner always holds every committed entry.
//
// Pre-vote: before bumping its term, a would-be candidate asks whether peers would vote for it.
// Peers refuse while they still hear from a live leader. A node that was partitioned away can
// therefore not force a healthy leader to step down by returning with a huge term.
final class ElectionHandler {

  private final RaftNode node;
  private final Set<String> votes = new HashSet<>();
  private final Set<String> preVotes = new HashSet<>();
  private boolean preVoting;

  // Creates the election logic for a node.
  ElectionHandler(RaftNode node) {
    this.node = node;
  }

  // Starts a (pre-)election when the timer fires and this node is not the leader.
  void onElectionTimeout() {
    if (node.role == Role.LEADER) {
      return;
    }
    if (node.config.preVote() && node.config.clusterSize() > 1) {
      startPreVote();
    } else {
      node.becomeCandidate();
    }
  }

  // Asks every peer "would you vote for me in term + 1?" without changing any term.
  private void startPreVote() {
    preVoting = true;
    preVotes.clear();
    preVotes.add(node.config.nodeId());
    node.resetElectionTimer();
    long term = node.currentTerm;
    RequestVoteRequest req =
        new RequestVoteRequest(
            term + 1, node.config.nodeId(), node.log.lastIndex(), node.log.lastTerm(), true);
    for (String peer : node.config.peers()) {
      node.transport
          .requestVote(peer, req)
          .whenComplete((resp, err) -> node.run(() -> onPreVoteResponse(peer, term, resp, err)));
    }
  }

  // Counts pre-vote grants; with a majority the node starts a real election.
  private void onPreVoteResponse(
      String peer, long termAtSend, RequestVoteResponse resp, Throwable err) {
    if (err != null || !preVoting || node.currentTerm != termAtSend) {
      return;
    }
    if (!resp.voteGranted()) {
      node.stepDownIfHigherTerm(resp.term());
      return;
    }
    preVotes.add(peer);
    if (preVotes.size() >= node.config.quorum()) {
      preVoting = false;
      node.becomeCandidate();
    }
  }

  // Abandons a pre-vote round (called when the node becomes a follower).
  void cancelPreVote() {
    preVoting = false;
    preVotes.clear();
  }

  // Sends RequestVote for the current term to every peer; a one-node group wins at once.
  void requestVotes() {
    votes.clear();
    votes.add(node.config.nodeId());
    if (votes.size() >= node.config.quorum()) {
      node.becomeLeader();
      return;
    }
    long term = node.currentTerm;
    RequestVoteRequest req =
        new RequestVoteRequest(
            term, node.config.nodeId(), node.log.lastIndex(), node.log.lastTerm(), false);
    for (String peer : node.config.peers()) {
      node.transport
          .requestVote(peer, req)
          .whenComplete((resp, err) -> node.run(() -> onVoteResponse(peer, term, resp, err)));
    }
  }

  // Counts granted votes and becomes leader once a majority is reached in the same term.
  private void onVoteResponse(
      String peer, long termAtSend, RequestVoteResponse resp, Throwable err) {
    if (err != null || node.stepDownIfHigherTerm(resp.term())) {
      return;
    }
    if (node.role != Role.CANDIDATE || node.currentTerm != termAtSend || !resp.voteGranted()) {
      return;
    }
    votes.add(peer);
    if (votes.size() >= node.config.quorum()) {
      node.becomeLeader();
    }
  }

  // Decides a (pre-)vote. Real votes are granted only if the term is current, this node has not
  // voted for someone else, and the candidate's log is at least as up to date.
  RequestVoteResponse handleRequestVote(RequestVoteRequest req) {
    if (req.preVote()) {
      return new RequestVoteResponse(node.currentTerm, shouldGrantPreVote(req));
    }
    if (req.term() < node.currentTerm) {
      return new RequestVoteResponse(node.currentTerm, false);
    }
    node.stepDownIfHigherTerm(req.term());
    boolean canVote = node.votedFor == null || node.votedFor.equals(req.candidateId());
    boolean grant = canVote && isCandidateLogUpToDate(req.lastLogTerm(), req.lastLogIndex());
    if (grant) {
      node.votedFor = req.candidateId();
      node.persistHardState();
      node.resetElectionTimer();
    }
    return new RequestVoteResponse(node.currentTerm, grant);
  }

  // Grants a pre-vote only for a newer term, with an up-to-date log, and when this node has not
  // heard from a live leader within the minimum election timeout.
  private boolean shouldGrantPreVote(RequestVoteRequest req) {
    if (req.term() <= node.currentTerm || node.role == Role.LEADER) {
      return false;
    }
    long sinceLeader = node.loop.nowMillis() - node.lastLeaderContactMillis;
    if (node.leaderId != null && sinceLeader < node.config.electionTimeoutMinMillis()) {
      return false;
    }
    return isCandidateLogUpToDate(req.lastLogTerm(), req.lastLogIndex());
  }

  // Returns true if the candidate's last term is higher, or equal with a last index at least ours
  // (Raft section 5.4.1, "election restriction").
  boolean isCandidateLogUpToDate(long lastLogTerm, long lastLogIndex) {
    long myTerm = node.log.lastTerm();
    return lastLogTerm > myTerm || (lastLogTerm == myTerm && lastLogIndex >= node.log.lastIndex());
  }
}
