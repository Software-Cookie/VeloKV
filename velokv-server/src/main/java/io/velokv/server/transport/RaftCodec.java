package io.velokv.server.transport;

import com.google.protobuf.ByteString;
import io.velokv.proto.AppendEntriesRequest;
import io.velokv.proto.AppendEntriesResponse;
import io.velokv.proto.LogEntry;
import io.velokv.proto.RequestVoteRequest;
import io.velokv.proto.RequestVoteResponse;
import io.velokv.raft.message.RaftMessages;
import java.util.ArrayList;
import java.util.List;

// Converts between the raft module's records and the protobuf messages sent over gRPC.
final class RaftCodec {

  private RaftCodec() {}

  // Converts a vote request to protobuf for the given group.
  static RequestVoteRequest toProto(int groupId, RaftMessages.RequestVoteRequest r) {
    return RequestVoteRequest.newBuilder()
        .setGroupId(groupId)
        .setTerm(r.term())
        .setCandidateId(r.candidateId())
        .setLastLogIndex(r.lastLogIndex())
        .setLastLogTerm(r.lastLogTerm())
        .setPreVote(r.preVote())
        .build();
  }

  // Converts a protobuf vote request to the raft record.
  static RaftMessages.RequestVoteRequest fromProto(RequestVoteRequest r) {
    return new RaftMessages.RequestVoteRequest(
        r.getTerm(), r.getCandidateId(), r.getLastLogIndex(), r.getLastLogTerm(), r.getPreVote());
  }

  // Converts a vote response to protobuf.
  static RequestVoteResponse toProto(RaftMessages.RequestVoteResponse r) {
    return RequestVoteResponse.newBuilder()
        .setTerm(r.term())
        .setVoteGranted(r.voteGranted())
        .build();
  }

  // Converts a protobuf vote response to the raft record.
  static RaftMessages.RequestVoteResponse fromProto(RequestVoteResponse r) {
    return new RaftMessages.RequestVoteResponse(r.getTerm(), r.getVoteGranted());
  }

  // Converts an AppendEntries request to protobuf for the given group.
  static AppendEntriesRequest toProto(int groupId, RaftMessages.AppendEntriesRequest r) {
    AppendEntriesRequest.Builder b =
        AppendEntriesRequest.newBuilder()
            .setGroupId(groupId)
            .setTerm(r.term())
            .setLeaderId(r.leaderId())
            .setPrevLogIndex(r.prevLogIndex())
            .setPrevLogTerm(r.prevLogTerm())
            .setLeaderCommit(r.leaderCommit());
    for (io.velokv.raft.log.LogEntry e : r.entries()) {
      b.addEntries(
          LogEntry.newBuilder()
              .setIndex(e.index())
              .setTerm(e.term())
              .setType(e.type().ordinal())
              .setData(ByteString.copyFrom(e.data())));
    }
    return b.build();
  }

  // Converts a protobuf AppendEntries request to the raft record.
  static RaftMessages.AppendEntriesRequest fromProto(AppendEntriesRequest r) {
    List<io.velokv.raft.log.LogEntry> entries = new ArrayList<>(r.getEntriesCount());
    for (LogEntry e : r.getEntriesList()) {
      entries.add(
          new io.velokv.raft.log.LogEntry(
              e.getIndex(),
              e.getTerm(),
              io.velokv.raft.log.LogEntry.Type.values()[e.getType()],
              e.getData().toByteArray()));
    }
    return new RaftMessages.AppendEntriesRequest(
        r.getTerm(),
        r.getLeaderId(),
        r.getPrevLogIndex(),
        r.getPrevLogTerm(),
        entries,
        r.getLeaderCommit());
  }

  // Converts an AppendEntries response to protobuf.
  static AppendEntriesResponse toProto(RaftMessages.AppendEntriesResponse r) {
    return AppendEntriesResponse.newBuilder()
        .setTerm(r.term())
        .setSuccess(r.success())
        .setMatchIndex(r.matchIndex())
        .setConflictTerm(r.conflictTerm())
        .setConflictIndex(r.conflictIndex())
        .build();
  }

  // Converts a protobuf AppendEntries response to the raft record.
  static RaftMessages.AppendEntriesResponse fromProto(AppendEntriesResponse r) {
    return new RaftMessages.AppendEntriesResponse(
        r.getTerm(), r.getSuccess(), r.getMatchIndex(), r.getConflictTerm(), r.getConflictIndex());
  }
}
