# Consensus benchmark

`cargo bench -p mysticeti-consensus --bench consensus` measures throughput and latency like the
[Mysticeti paper](https://arxiv.org/abs/2310.14821) (section VII): 512-byte transactions at a
constant rate, two leaders per round, latency from submission to commit averaged over all
transactions and validators, and delays between validators in 13 AWS regions (ten validators use the first ten).

It covers consensus only. Executing transactions in the EVM is not included and will be the limit for
most real workloads.

## Results

Measured on an Apple M3 Pro (12 cores, 36 GB) with all validators on this one computer. "Prototype"
is Mysten Labs' [reference implementation](https://github.com/MystenLabs/mysticeti) (commit
`3b78b12`) on the same computer, with the same delays added to its connections.

| Validators | Down | Load (tx/s) | This crate | Prototype | Paper |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 10 | 0 | 10,000 | 307–312 ms | 330 ms | < 1 s |
| 10 | 0 | 50,000 | 313–316 ms | 351 ms | < 1 s |
| 10 | 0 | 100,000 | 319–597 ms | 355–408 ms, once 8.8 s | < 1 s |
| 10 | 0 | 200,000 | 446–677 ms | 4.5–8.7 s | < 1 s |
| 10 | 3 | 10,000 | 275 ms | 284 ms | < 1 s |
| 50 | 0 | 10,000 | 406–450 ms | 830–1,132 ms | < 1 s |

Average latencies; ranges are the results of two to four runs, single values of one run. Differences
of a few percent are within the noise. At 200,000 tx/s the slowest 5% of transactions took 0.9 to
2.0 s with this crate. The prototype was measured from about 5 seconds after its load began, which
may be too early for 50 validators, so its numbers there may be too high.

 Both implementations run without
waiting for the disk here, because that is how the prototype is benchmarked. With durable writes
(the way a node runs), this crate takes 340 ms at 10,000 tx/s, 351 ms at 50,000 tx/s and 311 ms
with three validators down. At 100,000 tx/s ten validators overload the
single SSD they share, and latency grew to 4.6 s.

One validator on one core, receiving the blocks of nine others, with durable writes:

| Transactions per block | Committed tx/s |
| ---: | ---: |
| 100 | 139,000 |
| 1,000 | 779,000 |
| 4,000 | 1,068,000 |

## Compared to the paper

* **Latency** matches without waiting for the disk: the average is below one second at every load that
  was measured, also with the maximum number of crashed validators. With durable writes this was
  only confirmed up to 50,000 tx/s, because the validators share one disk.
* **Throughput** of a network was only confirmed up to 200,000 tx/s. The paper reports 300,000 to
  400,000 tx/s on 10 and 50 servers with 32 vCPUs each. Higher loads were
  not tried, because ten validators would need an estimated 30 GB of memory or more on one computer. The second table shows that processing the blocks would not be
  the bottleneck, but it does not replace a test on separate machines.

## What is and is not realistic

* Real: encoding, hashing, signatures, verification, storage and all protocol logic, in one thread
  per validator like in the node.
* Emulated: the network. Delays follow from the distance between regions. Bandwidth is unlimited and
  no message is lost, while the prototype uses TCP connections on the loopback interface.
* The benchmark allows blocks of 10,000 transactions and a round every 20 ms, like the prototype.
  The node's defaults are more careful: blocks of 1 MiB, one leader and at most ten rounds per
  second. With them, latency is 433 ms at 10,000 tx/s.
* The prototype was measured with Rust 1.93, `CONSENSUS_ONLY=1` and `LEADERS=2`; the last one and the
  delays needed a small patch, which is not part of this repository.

## Single configurations

```bash
cargo bench -p mysticeti-consensus --bench consensus -- network --load 50000 --faults 3 --warmup-seconds 12
cargo bench -p mysticeti-consensus --bench consensus -- capacity --transactions-per-block 2000
```

Loads above 200,000 tx/s with ten validators may exhaust the memory of a computer. With crashed
validators, use a warm-up of at least 12 seconds: the others wait for them during the first rounds.
