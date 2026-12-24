RJDAP-PAMM v1.0 - Reliable Job Dispatch & Aggregation Protocol (Phase 2)
========================================================================
Team: Peter Ashraf Selim Dawoud (24P0234), Ali Mohamed Abdalla Khalil (24P0221),
      Marwan Ashraf Attia (24P0101), Mazen Mohamed Kandil (24P0423)
Demo video: <paste link here, access = "anyone with the link can view">

A Command Hub hands out 1000 hash-search tasks to 4+ workers over UDP and
registers every result exactly once, even with loss, delay or crashed workers.

REQUIREMENTS
  Python 3.8+, standard library only.
  Optional: Wireshark (Windows) or tcpdump (Linux) for pcaps, tc/netem on Linux.

RUN
  python -m unittest test_protocol                     unit tests
  python run_baseline.py                               one baseline run
  python run_experiments.py --scenario all --runs 5    every scenario x5 (~15 min)
  python analyze.py                                    tables and graphs
  python make_evidence.py                              pcap/log excerpts (needs tshark)

  One scenario:  python run_experiments.py --scenario baseline|crash|loss|delay|loss_sweep
  Linux, netem:  chmod +x run_experiments.sh && ./run_experiments.sh [scenario]
  By hand:       python server.py, then python worker.py --label 1 (and 2, 3, 4)

FILES
  server.py  worker.py      Command Hub and worker
  protocol.py               header, messages, fragmentation, RTO, adaptive heartbeat
  netsim.py                 seeded loss/delay for systems without netem
  run_experiments.py/.sh    test scenarios with acceptance checks
  run_baseline.py           shortcut for the baseline scenario
  analyze.py                builds results/REPORT.md and results/plots/
  make_evidence.py          builds the excerpts in evidence/
  test_protocol.py          unit tests
  rjdap.lua                 Wireshark dissector (wireshark -X lua_script:rjdap.lua x.pcap)
  netem_commands.txt        exact netem commands per scenario

  docs/                     Mini-RFC (Word, plus the source of sections 4-7)
  results/                  raw data: logs, pcaps, CSVs, REPORT.md, plots
  evidence/                 pcap/log excerpts, unit test output, campaign console output
  phase1/                   Phase 1 code, logs and documents

SCENARIOS (pass/fail is written to results/<run>/acceptance.txt)
  baseline  no impairment               1000/1000 done, no duplicate executions
  crash     worker 1 killed at 25 %     detected, its tasks reassigned, 100 % done
  loss      10 % loss                   duplicates dropped, nothing counted twice
  delay     150 ms on server output     no crash, bounded retransmissions
  loss_xx   0/2/5/10/15/20 % loss       data for the loss vs reassignment graph

  By default loss and delay are simulated by netsim.py with fixed seeds (run k uses
  42+k-1). The submitted results were measured this way on Windows. For real netem on
  Linux use run_experiments.sh or --mode netem.

EACH RUN FOLDER  (results/<time>_<scenario>_seed42/run<k>/)
  server.log, worker_<i>.log    every packet sent and received
  *_metrics.json                metrics per process
  tasks.csv                     history of every task
  capture.pcap                  first 2 runs of each scenario
