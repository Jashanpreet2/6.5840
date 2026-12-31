# Raft

An implementation of the Raft consensus algorithm in Go, based on the [Raft paper](https://pdos.csail.mit.edu/6.824/papers/raft-extended.pdf). It was built for the labs in MIT's distributed systems course, [6.5840](https://pdos.csail.mit.edu/6.824/).

## The problem

Say a bank keeps balances on two servers, S1 and S2, and you have $85.80. You spend $10 through S1. Before S1 tells S2 about it, you spend another $10 through S2, which still thinks you have $85.80. Both servers now say $75.80. You spent $20 but only lost $10.

Raft fixes this by making the servers agree on one ordered list of changes, called the log. A change only counts once most of the servers have it. The group keeps working as long as more than half of the servers are up and can reach each other.

## How it works

**Leader election.** One server is the leader and handles all new changes. It sends a heartbeat to the others every 100 ms. If a server hears nothing for 240 to 440 ms, it asks the others for votes. It needs votes from a majority to become leader. The wait is random so that servers rarely start elections at the same time.

**Log replication.** The leader adds each change to its own log and sends it to the others. If a follower's log doesn't match, it replies with where the mismatch starts, so the leader can skip back in one step instead of going entry by entry.

**Committing.** Once a majority has an entry from the leader's current term, that entry and everything before it is committed. Each server then passes committed entries, in order, to the program using Raft.

**Crash recovery.** Each server saves its term, vote and log, and loads them when it restarts.

**Snapshots.** The log would grow forever, so the program using Raft can save its state as a snapshot and Raft drops the entries it covers. If a follower is so far behind that the leader has already dropped what it needs, the leader sends the snapshot instead.

## Code

All of my code is in `raft.go`. The other Go files here are the course's test code and helpers.

| Function | What it does |
| --- | --- |
| `Make` | Starts a server and its background goroutines |
| `Start` | Adds a new change, if this server is the leader |
| `ticker`, `startElection` | Notice a missing leader and run an election |
| `heartbeats` | Sends the leader's heartbeats |
| `syncer` | Keeps one follower's log up to date. The leader has one running per follower |
| `committer` | Passes committed entries to the program using Raft |
| `RequestVote`, `AppendEntry`, `InstallSnapshot` | Handle messages from other servers |
| `Snapshot` | Drops log entries covered by a snapshot |

