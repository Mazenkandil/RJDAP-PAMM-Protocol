RJDAP-PAMM v1.0 - Reliable Job Dispatch & Aggregation Protocol
==============================================================
Team: Peter Ashraf Selim Dawoud (24P0234), Ali Mohamed Abdalla Khalil (24P0221),
      Marwan Ashraf Attia (24P0101), Mazen Mohamed Kandil (24P0423)
Demo video: https://drive.google.com/drive/folders/1k0XniqQPpphF4DgI2Mb_emjOE3sOcKZ0?usp=sharing

A Command Hub hands out 1000 hash-search tasks to 4+ workers over UDP and
registers every result exactly once, even with loss, delay or crashed workers.

REQUIREMENTS
  Python 3.8+. The protocol uses only the standard library.
  Optional: matplotlib for the plots; Wireshark (Windows) or tcpdump (Linux) for pcaps;
  tc/netem on Linux.
  Measured with: Windows 11, Python 3.12.12, Wireshark 4.6.9, i7-8705G, 16 GB RAM.
  Plots made with: Python 3.14.3, matplotlib 3.10.8.
  If analyze.py can't find matplotlib, run it with the Python that has it, for example
  py analyze.py, or install it with: pip install matplotlib

RUN
  python -m unittest test_protocol                     unit tests
  python run_baseline.py                               one baseline run
  python run_experiments.py --scenario all --runs 5    all 75 runs (~35 min)
  python analyze.py                                    tables and graphs
  python stress_test.py                                30 heavy-loss runs (~2 min)
  python make_evidence.py                              pcap/log excerpts (needs tshark)

  One scenario:  python run_experiments.py --scenario NAME   (names are listed below)
  Linux, netem:  chmod +x run_experiments.sh && ./run_experiments.sh [scenario]
  By hand:       python server.py, then python worker.py --label 1 (and 2, 3, 4)

FILES
  server.py  worker.py      Command Hub and worker
  protocol.py               header, messages, fragmentation, RTO, heartbeat, window
  netsim.py                 seeded loss/delay for systems without netem
  run_experiments.py/.sh    test scenarios with acceptance checks
  run_baseline.py           shortcut for the baseline scenario
  analyze.py                builds results/REPORT.md and results/plots/
  make_evidence.py          builds the excerpts in evidence/
  test_protocol.py          unit tests
  stress_test.py            many short runs at 20-30 % loss, to find rare failures
  rjdap.lua                 Wireshark dissector (wireshark -X lua_script:rjdap.lua x.pcap)
  netem_commands.txt        exact netem commands per scenario

  docs/                     Mini-RFC, technical report, slides
  results/                  raw data: logs, pcaps, CSVs, REPORT.md, plots
  evidence/                 short pcap and log excerpts
  phase1/  phase2/          what we handed in for the earlier phases

SCENARIOS (pass/fail is written to results/<run>/acceptance.txt)
  baseline  no impairment               1000/1000 done, no duplicate executions
  crash     worker 1 killed at 25 %     detected, its tasks reassigned, 100 % done
  loss      10 % loss                   duplicates dropped, nothing counted twice
  delay     150 ms on server output     no crash, bounded retransmissions
  loss_sweep  0/2/5/10/15/20 % loss     data for the loss vs reassignment graph
  compare   the four above again with a simple version (one task at a time, fixed
            timers), plus delay with the window fixed at 4
  all       everything above

LOSS AND DELAY
  On Windows they are simulated by netsim.py with fixed seeds (run k uses 42+k-1). All
  submitted results were measured this way. The netem scripts for Linux have not been
  run yet. run_experiments.sh applies and removes these commands by itself:

  loss 10 %:     sudo tc qdisc add dev lo root netem loss 10%
  delay 150 ms:  sudo tc qdisc add dev lo root handle 1: prio
                 sudo tc qdisc add dev lo parent 1:3 handle 30: netem delay 150ms
                 sudo tc filter add dev lo protocol ip parent 1:0 prio 3 u32 \
                      match ip sport 9000 0xffff flowid 1:3
  remove:        sudo tc qdisc del dev lo root

EACH RUN FOLDER  (results/<time>_<scenario>_seed42/run<k>/)
  server.log, worker_<i>.log    every packet sent and received
  *_metrics.json                metrics per process
  tasks.csv                     history of every task
  capture.pcap                  first 2 runs of each scenario
