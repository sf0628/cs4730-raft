# Project 4: Raft

Team members:
- Sophia Fu 
- Saumya Suripeddi
- Xueyi Tang

## High-Level Approach

Each replica is a single Python process that runs a single-threaded,
event-driven loop. One iteration of the loop is one round:

1. Call `select()` on the replica's UDP socket with a 10 ms timeout.
2. Read and handle every message that has arrived.
3. If the replica is the leader and logged new puts this round, send one
   `append_entries` per follower with everything that follower is missing.
4. Check timers: start an election, send heartbeats, or step down after losing
   the majority.

Replicas take one of three roles: follower, candidate, leader.

- Elections: A follower whose election timer runs out (a
  random value between 300 and 600 ms) becomes a candidate. It increments its
  term and multicasts `request_vote`. It becomes leader once a majority (3 of
  5) grants its vote. Any message with a higher term turns the receiver into a
  follower in that term.
- Log replication: The leader appends each put to its log and
  sends it to the followers in `append_entries`. A follower accepts the entries
  only if its entry at `prev_log_index` has term `prev_log_term`. An entry
  commits once a majority stores it. The leader then applies it to its
  dictionary and replies `ok` to the client. Every `append_entries` carries
  `leader_commit`, so followers learn about commits from the next message. An
  empty `append_entries` is the heartbeat, sent every 100 ms.
- Safety: A replica grants its vote only to a
  candidate whose log is at least as up to date as its own. A leader commits
  by counting replicas only for entries from its current term.

Custom messages (each also carries `src`, `dst`, `leader`, and `type`):

| type              | fields                                                                | sent by       |
|-------------------|-----------------------------------------------------------------------|---------------|
| `request_vote`    | term, last_log_index, last_log_term                                   | candidate (multicast) |
| `vote`            | term, vote_granted                                                    | any replica   |
| `append_entries`  | term, prev_log_index, prev_log_term, entries, leader_commit           | leader        |
| `append_response` | term, success, match_index                                            | follower      |

### Changes the High Level Approach

1. **Requests are queued during elections.** The design left open whether a
   replica that does not know the leader should reply `fail` or queue the
   request. We queue it. The simulator counts every `fail` as a failure but
   never times out on its own, so a queued request redirected a few hundred
   milliseconds later costs nothing. Once the replica learns who the leader
   is, it handles everything in the queue.
2. **A leader that steps down still answers its own pending puts.** The design
   said only the leader replies to clients. We found that a leader can accept
   a put and step down before the put commits. If no one answered, the client
   would never get a reply. If the old leader replied `redirect` and the entry
   committed anyway, the client's view of the key would be out of date. So
   each replica answers exactly the puts it accepted. It replies `ok` when the
   entry commits, even if it is now a follower. It replies `redirect` if the
   entry is removed from its log by a conflicting entry from a newer leader.
   Each MID still gets exactly one reply.
3. **No-op entry on election.** A new leader immediately appends an empty
   entry in its own term. Once a majority stores it, it commits along with
   every older entry. This is how the commit rule from Section 5.4.2 takes
   effect without waiting for the next client put.
4. **A new leader delays gets.** A new leader's dictionary may be missing
   writes that were committed but that it had not yet applied. It holds gets
   until it has committed an entry from its own term, then answers them.
5. **Backing up on a mismatch.** On a failed `append_entries`, the follower uses
   `match_index` to tell the leader where to back up to: the end of its log if
   its log is shorter, otherwise one entry earlier. The leader can then skip
   straight past a short log instead of backing up one entry per round trip.
6. **Step-down timing.** A leader steps down if it has not received an
   `append_response` from a majority within 300 ms (the shortest election
   timeout). A get that arrives at a leader in that state gets `fail`. This is
   when a new leader could first exist on the other side of a partition.
7. **Message size.** One `append_entries` carries at most 50 entries, so a
   follower that is far behind after a partition never receives a UDP packet
   larger than 64 KB. If more remain, the leader sends the next group as soon
   as the follower responds.


## Challenges
- **Stale reads during partitions.** A leader on the minority side of a
  `part_hard` partition still believes it is leader. It can still receive
  gets, and its dictionary may be older than the new leader's. Because of
  this, a leader serves gets only while it has heard from a majority within
  one election timeout.
- Keeping pending puts correct across leader changes. Deciding who
  answers a put whose leader steps down was the subtlest part (see change 2
  above).
- Delayed and duplicate messages. On a lossy network an old
  `append_entries` can arrive after a newer one. Followers therefore remove
  log entries only when there is a real term conflict, never just because a
  message is shorter than their log.


## Good Properties of the Design

- `ok` is sent only after a majority stores the entry. The
  voting restriction guarantees every future leader has it.
- Each replica votes once per term, and a candidate needs a majority of votes 
  so at most one leader per term.
- Committed entries are never overwritten, and there is
  an assertion that a follower never removes a committed entry.
- A leader answers gets only after committing an entry in its term and
  while a majority has recently responded to it so no stale reads.
- Exactly one reply per request. Pending puts are tracked by MID. A
  retried put whose MID is already in the log is not appended again.
- Few client failures. Requests are queued, not failed, while no leader is
  known. Followers redirect to the leader they know, and every message carries
  the current leader.
- Heartbeats carry any entries a follower is missing,
  so a dropped `append_entries` is resent within 100 ms. Followers whose logs
  have diverged are caught up quickly through the `match_index` hint.
- All puts read in one loop iteration go out in a
  single `append_entries` per follower, with no artificial waiting.

## Testing

We ran the simulator after each step.
- Each of the 13 Project 4 configs (simple-1/2,
  unreliable-1/2/3, crash-1–4, partition-1–4) passed every correctness check
  when run with `./run -s configs/<test>.json`. In every run there were 0
  incorrect gets, 0 duplicate responses, and 0 failed gets or puts. The only
  unanswered requests were 1–3 puts in crash-3 and crash-4. Those were puts
  held by a leader at the moment it was killed, which it could not answer.
- For crash and partition configs we ran with
  `RAFT_DEBUG=1 ./run configs/<test>.json` and followed the logs to check that
  a new leader appears within a few hundred ms of a kill, and that a
  partitioned leader steps down.

## Contributions
**Sophia:** I set up the select loop with timers, election, heartbeats, redirect, holding 
requests while no leader is known. Additionally, log and dictionary on the leader 
and answering locally, replication with append entries, and resends, and catching diverging logs.
