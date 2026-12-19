# Project 4: Raft

Team members:
- Sophia Fu

## High-Level Approach

Each replica is a single Python process that runs a single-threaded,
event-driven loop. One iteration of the loop is one round:

1. Call `select()` on the replica's UDP socket with a 10 ms timeout.
2. Read and handle every message that has arrived.
3. If the replica is the leader, send at most one `append_entries` per
   follower, and only to followers that have an entry not yet sent to them.
   The message carries everything that follower is still missing.
4. Check timers: start an election, send heartbeats, or step down after losing
   the majority.

Replicas take one of three roles: follower, candidate, leader.

- Elections: A follower whose election timer runs out (a
  random value between 450 and 900 ms) becomes a candidate. It increments its
  term and multicasts `request_vote`. It becomes leader once a majority (3 of
  5) grants its vote. Any message with a higher term turns the receiver into a
  follower in that term.
- Log replication: The leader appends each put to its log and
  sends it to the followers in `append_entries`. A follower accepts the entries
  only if its entry at `prev_log_index` has term `prev_log_term`. An entry
  commits once a majority stores it. The leader then applies it to its
  dictionary and replies `ok` to the client. Every `append_entries` carries
  `leader_commit`, so followers learn about commits from the next message. An
  empty `append_entries` is the heartbeat, sent to a follower that has not
  heard from the leader for 150 ms.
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
2. **The leader that commits a put answers it.** The design said only the
   leader replies to clients. We found that a leader can accept a put and
   step down or crash before the put commits. If no one answered, the client
   would never learn the key had changed, and its next get would look wrong.
   If the old leader replied `redirect` and the entry committed anyway, the
   client's view of the key would also be out of date. So the leader that
   advances the commit index past an entry replies `ok` for it, even if an
   earlier leader accepted the put (each entry stores the client and MID). A
   new leader does this for every entry after the commit index it had when it
   was elected. The replica that accepted a put replies `redirect` if the
   entry is removed from its log by a conflicting entry from a newer leader.
   One case can produce a duplicate reply: a leader commits a put, replies,
   and crashes before followers learn of the commit, so the next leader
   commits and answers it again. We accept this. A duplicate costs a little
   on the performance score, while a missing reply leads to a failed get.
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
6. **Step-down timing and leader lease.** A leader steps down if it has not
   received an `append_response` from a majority within 400 ms, its lease. A
   get that arrives at a leader in that state gets `fail`. The design relied
   on election timing alone to guarantee no new leader existed during the
   lease, and that was not enough: a follower that had just answered the
   leader could still vote right away for a candidate whose own timer had run
   out. Now a follower that accepted an `append_entries` within the last
   450 ms (the shortest election timeout), or a leader that still holds its
   lease, ignores `request_vote` completely: no vote and no term change. The
   lease is 50 ms shorter than that, so it always ends before any replica that
   counted toward it can help elect someone else, even allowing for message
   delay.
7. **Message size.** One `append_entries` carries at most 50 entries, so a
   follower that is far behind after a partition never receives a UDP packet
   larger than 64 KB. If more remain, the leader sends the next group in the
   round the follower's response arrives.
8. **Fewer messages between replicas.** The design sent a new
   `append_entries` whenever there were new puts, and again whenever a
   follower that was still behind responded. Under a steady stream of puts
   these overlapped: one follower could get several messages per round, each
   repeating entries already on their way. The leader now records the last
   index it sent to each follower and sends at most one `append_entries` per
   follower per round, only when there is an entry that follower has not been
   sent. Lost messages are still covered by the heartbeat, which resends
   everything the follower has not acknowledged. Once a full group of 50
   entries is unacknowledged, the leader waits for a response before sending
   more, so a crashed follower receives only heartbeats. We also raised the heartbeat
   interval from 100 to 150 ms and the election timeout from 300–600 to
   450–900 ms, because heartbeats and their responses were about 40% of all
   messages in simple-2.


## Challenges
- **Stale reads during partitions.** A leader on the minority side of a
  `part_hard` partition still believes it is leader. It can still receive
  gets, and its dictionary may be older than the new leader's. Because of
  this, a leader serves gets only while it has heard from a majority within
  its lease. Our first version of the lease had a race. A grading run caught
  one incorrect get in a partition test. The most likely cause is that a
  leader answered a get from its old dictionary after another side had
  already elected a new leader and committed a newer value. Followers could vote immediately
  after answering the old leader, and the lease was as long as the shortest
  election timeout, so the two could overlap by a few milliseconds. Change 6
  closes this by having followers refuse votes while their leader is alive,
  and by making the lease shorter than that refusal window.
- Keeping pending puts correct across leader changes. Deciding who
  answers a put whose leader steps down was the subtlest part. Our first
  version had only the accepting replica answer. When that replica was a
  leader that crashed after replicating a put but before committing it, the
  next leader committed the put and nobody answered. The client still
  expected the old value, so its next get counted as incorrect (seen in
  advanced-3). Change 2 now has the committing leader answer.
- Delayed and duplicate messages. On a lossy network an old
  `append_entries` can arrive after a newer one. Followers therefore remove
  log entries only when there is a real term conflict, never just because a
  message is shorter than their log.
- Message count. Our first version used 5,000–7,700 messages in the write-heavy
  tests, above the 5,000 limit. Counting messages by type showed two causes:
  the leader resending entries that were already on their way to a follower,
  and heartbeats with their responses. Change 8 above fixes both. In simple-2
  it brought the count from 7,667 to 3,300–3,900, and every test is now under
  its full-credit message limit. A first version of the fix kept sending to a
  crashed follower every round once it was more than 50 entries behind, which
  pushed crash-2 to 6,000 messages, so the leader now waits for a response
  after a full group. Longer timeouts mean a crashed leader is noticed later,
  so we kept the increase small. Median latency in the write-heavy tests is
  still around 4–7 ms, close to the 5 ms full-credit line, and varies from run
  to run.

## Good Properties of the Design

- `ok` is sent only after a majority stores the entry. The
  voting restriction guarantees every future leader has it.
- Each replica votes once per term, and a candidate needs a majority of votes 
  so at most one leader per term.
- Committed entries are never overwritten, and there is
  an assertion that a follower never removes a committed entry.
- A leader answers gets only after committing an entry in its term and
  while a majority has recently responded to it. Those followers refuse to
  vote for anyone else until after the lease ends, so no stale reads.
- One reply per request, except the rare duplicate described in change 2.
  Pending puts are tracked by MID. A retried put whose MID is already in the
  log is not appended again.
- Few client failures. Requests are queued, not failed, while no leader is
  known. Followers redirect to the leader they know, and every message carries
  the current leader.
- Heartbeats carry any entries a follower is missing,
  so a dropped `append_entries` is resent within 150 ms. Followers whose logs
  have diverged are caught up quickly through the `match_index` hint.
- All puts read in one loop iteration go out in a
  single `append_entries` per follower, with no artificial waiting, and a
  follower never gets a second message for entries already sent to it.

## Testing

We ran the simulator after each step.
- Each of the 13 Project 4 configs (simple-1/2,
  unreliable-1/2/3, crash-1–4, partition-1–4) passed every correctness check
  when run with `./run -s configs/<test>.json`. In every run there were 0
  incorrect gets, 0 duplicate responses, and 0 failed gets or puts. The only
  unanswered requests were 1–3 puts in crash-3 and crash-4. Those were puts
  held by a leader at the moment it was killed, which it could not answer.
- We ran all 17 configs with `./run all` before and after the
  message-count changes. All 17 passed both times. After the changes every
  test was under its full-credit message limit, down from none before, with
  failure counts still under their limits.
- A grading run and one of our own runs of advanced-3 each returned an
  incorrect get. Neither showed up in other runs, so after fixing them
  (changes 2 and 6) we ran the partition, crash and advanced configs several
  times in parallel to put the replicas under load, then ran `./run all`
  again. All 17 passed with no incorrect gets. The two leader-failure crash
  tests now get partial credit on duplicates (2 each) because of the trade
  described in change 2.
- For crash and partition configs we ran with
  `RAFT_DEBUG=1 ./run configs/<test>.json` and followed the logs to check that
  a new leader appears within a few hundred ms of a kill, and that a
  partitioned leader steps down.

## Contributions
**Sophia:** I set up the select loop with timers, election, heartbeats, redirect, holding 
requests while no leader is known. Additionally, log and dictionary on the leader 
and answering locally, replication with append entries, and resends, and catching diverging logs.
