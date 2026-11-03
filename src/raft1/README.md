<img width="1280" height="720" alt="image" src="https://github.com/user-attachments/assets/30f6e4d1-d08b-4f5d-bb69-aa6f869c7962" /># Raft Consensus Algorithm

Implementation of the Raft Consensus Algorithm. [Original paper](https://pdos.csail.mit.edu/6.824/papers/raft-extended.pdf)

## Problem Statement

Consensus is a difficult problem in distributed systems. Assume you operate a bank and have two servers called S1 and S2, which hold a KV store that contains the bank balance of users.

```json
{
  "Jashan": 85.8
}
```

This means that the user Jashan has a bank balance of $85.8.

1. When making a purchase of $10, the user would make a request to server S1. S1 would check that the bank balance has at least $10 available and approve the purchase.

<img width="892" height="690" alt="image" src="https://github.com/user-attachments/assets/340e4532-9462-48e2-bdeb-537d3033de28" />


2. But if S1 approves the request before communicating with S2 first, S2 would lag behind. S1 updates the bank balance to $75.8 while S2 still has the balance $85.8.

<img width="995" height="330" alt="image" src="https://github.com/user-attachments/assets/f501ef93-9b0b-4f0f-8790-fc2c70eeadce" />

3. During this brief period of time, the user could make a request to S2 and make another purchase of $10. S2 would then update the bank balance to $75.8. The user has now made purchases worth $20, but only $10 was deducted from their bank balance.

<img width="925" height="612" alt="image" src="https://github.com/user-attachments/assets/2438504e-7ad2-48f2-a6e2-18a39841fe66" />

4. Now the user has only deducted $10 from their bank balance but have received $20 in total.
<img width="905" height="585" alt="image" src="https://github.com/user-attachments/assets/22f0c712-52a8-403c-8aa4-71df3616a218" />


## Solution

This problem could be solved in several ways, and Raft is one of them. Raft is a consensus algorithm that allows us to build strongly consistent systems.

Strong consistency comes with a communication overhead and is not the best choice for all systems, but it's useful when it's required, such as in a banking system.
