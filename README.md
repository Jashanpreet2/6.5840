# Distributed systems in Go

My work for the labs in MIT's [6.5840: Distributed Systems](https://pdos.csail.mit.edu/6.824/). The course gives you starter code and tests, and you write the systems themselves.

## Finished

| Project | What it is |
| --- | --- |
| [MapReduce](src/mr) | Splits a big job across many worker processes. A coordinator hands out map and reduce tasks, and gives a task to another worker if the first takes longer than 10 seconds. |
| [MapReduce web page](web) | A small site for running MapReduce jobs: upload files, paste in your map and reduce functions, and get the results. This one isn't part of the course. |
| [Key/value server](src/kvsrv1) | Stores values by key. Each value has a version number, and a write only goes through if you have the latest version. This keeps a retried request from being applied twice. |
| [Distributed lock](src/kvsrv1/lock) | A lock built on the key/value server, so only one client at a time can hold it. |
| [Raft](src/raft1) | Keeps several servers in agreement on the same data, even if some of them crash. |

## In progress

| Project | Where it's at |
| --- | --- |
| [Replicated state machine](src/kvraft1/rsm) | A layer that lets any service run on top of Raft. Doesn't support snapshots yet. |
| [Key/value store on Raft](https://github.com/Jashanpreet2/6.5840/tree/head-2026-09-15/src/kvraft1) | The key/value server copied across several machines using Raft. It's on a separate branch and doesn't have snapshots yet. |

The last lab, a sharded key/value store (`src/shardkv1`), isn't started.
