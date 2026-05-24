from __future__ import annotations

"""Leader election simulator for the Bully and Ring algorithms.

Each node runs in its own process and communicates only through multiprocessing
queues. The coordinator collects logs and metrics for the assignment scenarios.
"""

import argparse
import os
import queue
import time
import multiprocessing
from dataclasses import dataclass
from multiprocessing import get_context
from typing import Any, Dict, List, Optional, Tuple

import json
NODES = 10
FAILED_LEADER = 10
MESSAGE_DELAY_SECONDS = 0.05
BULLY_ELECTION_TIMEOUT = 1.0
ACK_TIMEOUT = 0.05


@dataclass
class ScenarioResult:
    algorithm: str
    initiator: int
    messages: int
    hops: int
    simulated_time: float
    logs: List[str]
    leader: int


def next_alive(node_id: int, alive_nodes: List[int]) -> int:
    ring = sorted(alive_nodes)
    position = ring.index(node_id)
    return ring[(position + 1) % len(ring)]

LATENCY_S = 0.05  # 50ms simulated WAN latency
N_NODES = 10


def emit(event_queue, event_type: str, **payload: Any) -> None:
    payload["type"] = event_type
    event_queue.put(payload)


def send_message(
    sender_id: int,
    target_id: int,
    message: Dict[str, Any],
    queues: Dict[int, Any],
    event_queue,
    metrics: Dict[str, int],
    note: str = "",
) -> None:
    metrics["messages"] += 1
    # emit a global metric event so the controller can count every send
    emit(event_queue, "metric_message", sender=sender_id, target=target_id)
    hop = message.get("hop", 0)
    text = (
        f"Node {sender_id} -> Node {target_id} | {message['kind']} | hop={hop}"
        + (f" | {note}" if note else "")
    )
    emit(event_queue, "log", text=text)
    time.sleep(MESSAGE_DELAY_SECONDS)
    target_queue = queues.get(target_id)
    if target_queue is not None:
        target_queue.put(message)
    else:
        emit(event_queue, "log", text=f"Node {sender_id} -> Node {target_id} dropped (node down)")


def bully_node(
    node_id: int,
    inbox,
    queues: Dict[int, Any],
    event_queue,
    alive_nodes: List[int],
) -> None:
    state = "idle"
    active_epoch: Optional[int] = None
    leader_id: Optional[int] = None
    awaiting_coordinator = False
    election_deadline: Optional[float] = None
    metrics = {"messages": 0}
    shutdown = False

    def start_election(epoch: int, hop: int) -> None:
        nonlocal state, active_epoch, awaiting_coordinator, election_deadline
        if node_id == FAILED_LEADER:
            return
        if state == "leader":
            return
        if active_epoch == epoch and state == "waiting":
            return
        active_epoch = epoch
        awaiting_coordinator = True
        state = "waiting"
        election_deadline = time.perf_counter() + BULLY_ELECTION_TIMEOUT
        higher_nodes = [nid for nid in range(node_id + 1, NODES + 1) if nid in alive_nodes]
        for target_id in higher_nodes:
            send_message(
                node_id,
                target_id,
                {"kind": "ELECTION", "sender": node_id, "epoch": epoch, "hop": hop + 1},
                queues,
                event_queue,
                metrics,
            )

    while not shutdown:
        timeout = ACK_TIMEOUT
        if election_deadline is not None:
            timeout = max(0.0, min(timeout, election_deadline - time.perf_counter()))
        try:
            message = inbox.get(timeout=timeout)
        except queue.Empty:
            message = None

        if message is None:
            if state == "waiting" and election_deadline is not None and time.perf_counter() >= election_deadline:
                # Only become leader if this node has the highest ID among alive nodes
                if node_id == max(alive_nodes):
                    leader_id = node_id
                    state = "leader"
                    awaiting_coordinator = False
                    emit(event_queue, "log", text=f"Node {node_id} declares itself leader")
                    for target_id in [nid for nid in alive_nodes if nid != node_id]:
                        send_message(
                            node_id,
                            target_id,
                            {"kind": "COORDINATOR", "leader": node_id, "epoch": active_epoch, "hop": 1},
                            queues,
                        event_queue,
                        metrics,
                    )
                emit(event_queue, "leader", leader=node_id, messages=metrics["messages"])
                # also acknowledge locally so the controller counts the leader
                emit(event_queue, "ack", node=node_id, leader=node_id)
                election_deadline = None
            continue

        kind = message.get("kind")
        if kind == "START_ELECTION":
            emit(event_queue, "log", text=f"Node {node_id} receives start signal")
            start_election(message.get("epoch", 0), message.get("hop", 0))
        elif kind == "ELECTION":
            sender = message["sender"]
            epoch = message.get("epoch", 0)
            emit(event_queue, "log", text=f"Node {node_id} receives ELECTION from Node {sender}")
            if sender < node_id:
                send_message(
                    node_id,
                    sender,
                    {"kind": "OK", "sender": node_id, "epoch": epoch, "hop": message.get("hop", 0) + 1},
                    queues,
                    event_queue,
                    metrics,
                )
                if state != "waiting" and state != "leader":
                    start_election(epoch, message.get("hop", 0))
        elif kind == "OK":
            sender = message["sender"]
            emit(event_queue, "log", text=f"Node {node_id} receives OK from Node {sender}")
            if state == "waiting":
                awaiting_coordinator = True
                # reset a timeout: wait for coordinator announcement, otherwise re-run election
                election_deadline = time.perf_counter() + BULLY_ELECTION_TIMEOUT
        elif kind == "COORDINATOR":
            leader_id = message["leader"]
            emit(event_queue, "log", text=f"Node {node_id} learns leader is Node {leader_id}")
            state = "follower"
            awaiting_coordinator = False
            election_deadline = None
            emit(event_queue, "ack", node=node_id, leader=leader_id)
        elif kind == "SHUTDOWN":
            shutdown = True


def ring_node(
    node_id: int,
    inbox,
    queues: Dict[int, Any],
    event_queue,
    alive_nodes: List[int],
) -> None:
    metrics = {"messages": 0}
    leader_id: Optional[int] = None
    shutdown = False

    while not shutdown:
        try:
            message = inbox.get(timeout=ACK_TIMEOUT)
        except queue.Empty:
            continue

        kind = message.get("kind")
        if kind == "START_ELECTION":
            epoch = message.get("epoch", 0)
            origin = node_id
            collected = [node_id]
            emit(event_queue, "log", text=f"Node {node_id} starts ring election")
            target_id = next_alive(node_id, alive_nodes)
            send_message(
                node_id,
                target_id,
                {
                    "kind": "RING_ELECTION",
                    "origin": origin,
                    "epoch": epoch,
                    "ids": collected,
                    "hop": 1,
                },
                queues,
                event_queue,
                metrics,
            )
        elif kind == "RING_ELECTION":
            origin = message["origin"]
            epoch = message.get("epoch", 0)
            ids = list(message.get("ids", []))
            if node_id not in ids:
                ids.append(node_id)
            emit(event_queue, "log", text=f"Node {node_id} receives ring token {ids}")
            if node_id == origin and len(ids) > 1:
                leader_id = max(ids)
                emit(event_queue, "log", text=f"Node {node_id} determines leader Node {leader_id}")
                # announce leader summary for controller and self-ack
                emit(event_queue, "leader", leader=leader_id, messages=metrics["messages"])
                emit(event_queue, "ack", node=node_id, leader=leader_id)
                target_id = next_alive(node_id, alive_nodes)
                send_message(
                    node_id,
                    target_id,
                    {"kind": "LEADER", "leader": leader_id, "origin": origin, "epoch": epoch, "hop": 1},
                    queues,
                    event_queue,
                    metrics,
                )
            else:
                target_id = next_alive(node_id, alive_nodes)
                send_message(
                    node_id,
                    target_id,
                    {
                        "kind": "RING_ELECTION",
                        "origin": origin,
                        "epoch": epoch,
                        "ids": ids,
                        "hop": message.get("hop", 0) + 1,
                    },
                    queues,
                    event_queue,
                    metrics,
                )
        elif kind == "LEADER":
            leader_id = message["leader"]
            origin = message["origin"]
            epoch = message.get("epoch", 0)
            emit(event_queue, "log", text=f"Node {node_id} learns ring leader is Node {leader_id}")
            emit(event_queue, "ack", node=node_id, leader=leader_id)
            if node_id != origin:
                target_id = next_alive(node_id, alive_nodes)
                send_message(
                    node_id,
                    target_id,
                    {"kind": "LEADER", "leader": leader_id, "origin": origin, "epoch": epoch, "hop": message.get("hop", 0) + 1},
                    queues,
                    event_queue,
                    metrics,
                )
        elif kind == "SHUTDOWN":
            shutdown = True


def run_scenario(algorithm: str, initiator: int, output_dir: str) -> ScenarioResult:
    ctx = get_context("spawn")
    alive_nodes = [node_id for node_id in range(1, NODES + 1) if node_id != FAILED_LEADER]
    queues: Dict[int, Any] = {node_id: ctx.Queue() for node_id in alive_nodes}
    queues[FAILED_LEADER] = None
    event_queue = ctx.Queue()
    processes = []

    node_runner = bully_node if algorithm == "bully" else ring_node
    for node_id in alive_nodes:
        process = ctx.Process(
            target=node_runner,
            args=(node_id, queues[node_id], queues, event_queue, alive_nodes),
            daemon=True,
        )
        process.start()
        processes.append(process)

    start_time = time.perf_counter()
    epoch = int(start_time * 1000) % 1_000_000
    queues[initiator].put({"kind": "START_ELECTION", "epoch": epoch, "hop": 0})

    logs: List[str] = []
    ack_map: Dict[int, int] = {}
    leader: Optional[int] = None
    total_messages = 0
    scenario_start = time.perf_counter()
    scenario_timeout = 10.0  # max 10 seconds per scenario

    try:
        while time.perf_counter() - scenario_start < scenario_timeout:
            try:
                event = event_queue.get(timeout=0.2)
            except queue.Empty:
                continue

            if event["type"] == "log":
                logs.append(event["text"])
            elif event["type"] == "ack":
                ack_map[event["node"]] = event["leader"]
                logs.append(f"Node {event['node']} acknowledges leader Node {event['leader']}")
                # Break when all alive nodes have ack'd some leader; use the max leader ack'd
                if len(ack_map) == len(alive_nodes):
                    leader = max(ack_map.values())
                    break
            elif event["type"] == "metric_message":
                total_messages += 1
            elif event["type"] == "leader":
                # informational only; actual consensus determined by acks
                logs.append(f"Leader Node {event['leader']} is finalized")
        
        # If timeout or no consensus, pick the highest leader ack'd by any node
        if leader is None and ack_map:
            leader = max(ack_map.values())
    except KeyboardInterrupt:
        # allow user to cancel; proceed to shutdown children and return partial results
        emit(event_queue, "log", text=f"Run interrupted by user (initiator={initiator}, alg={algorithm})")
    finally:
        # Always attempt to shut down child nodes
        for node_id in alive_nodes:
            try:
                queues[node_id].put({"kind": "SHUTDOWN"})
            except Exception:
                pass

    simulated_time = time.perf_counter() - start_time

    for process in processes:
        process.join(timeout=2)
        if process.is_alive():
            try:
                process.terminate()
            except Exception:
                pass

    # Drain any final events emitted after the last ack/consensus.
    while True:
        try:
            event = event_queue.get_nowait()
        except queue.Empty:
            break
        if event["type"] == "log":
            logs.append(event["text"])
        elif event["type"] == "ack":
            # record but only accept unanimous leader already computed above
            logs.append(f"Node {event['node']} acknowledges leader Node {event['leader']}")
        elif event["type"] == "leader":
            leader = event["leader"]
        elif event["type"] == "metric_message":
            total_messages += 1

    if total_messages == 0:
        # Fallback for ring nodes that don't emit metric events for some reason.
        total_messages = sum(1 for line in logs if "->" in line)

    hops = 0
    for line in logs:
        if "hop=" in line:
            try:
                fragment = line.split("hop=")[1]
                value = int(fragment.split()[0])
                hops = max(hops, value)
            except Exception:
                pass

    return ScenarioResult(
        algorithm=algorithm,
        initiator=initiator,
        messages=total_messages,
        hops=hops,
        simulated_time=simulated_time,
        logs=logs,
        leader=leader or 0,
    )


def format_scenario_title(algorithm: str, initiator: int) -> str:
    scenario = "Best-Case" if initiator == 9 else "Worst-Case"
    return f"{algorithm.title()} | {scenario} Initiator (Node {initiator})"


def write_outputs(results: List[ScenarioResult], output_dir: str) -> None:
    os.makedirs(output_dir, exist_ok=True)

    for result in results:
        filename = f"{result.algorithm}_{'best' if result.initiator == 9 else 'worst'}.log"
        path = os.path.join(output_dir, filename)
        with open(path, "w", encoding="utf-8") as handle:
            handle.write(format_scenario_title(result.algorithm, result.initiator) + "\n")
            handle.write(f"Leader: Node {result.leader}\n")
            handle.write(f"Messages: {result.messages}\n")
            handle.write(f"Hops: {result.hops}\n")
            handle.write(f"Simulated Time: {result.simulated_time:.3f}s\n\n")
            for line in result.logs:
                handle.write(line + "\n")

    report_path = os.path.join(output_dir, "analysis_report.md")
    with open(report_path, "w", encoding="utf-8") as handle:
        handle.write("# Leader Election Analysis Report\n\n")
        handle.write("This report compares the Bully and Ring algorithms under best-case and worst-case initiator scenarios.\n\n")
        handle.write("| Algorithm | Scenario | Initiator | Leader | Messages | Hops | Simulated Time |\n")
        handle.write("| --- | --- | ---: | ---: | ---: | ---: | ---: |\n")
        for result in results:
            scenario = "Best-Case" if result.initiator == 9 else "Worst-Case"
            handle.write(
                f"| {result.algorithm.title()} | {scenario} | Node {result.initiator} | Node {result.leader} | {result.messages} | {result.hops} | {result.simulated_time:.3f}s |\n"
            )
        handle.write("\n## Notes\n\n")
        handle.write("- Each node runs in its own process and communicates only through queues.\n")
        handle.write("- Every send injects a 50ms delay to simulate WAN latency.\n")
        handle.write("- The ring implementation excludes the failed leader from the logical ring so the election can complete after failure detection.\n")


def main() -> None:
    parser = argparse.ArgumentParser(description="Simulate Bully and Ring leader election algorithms.")
    parser.add_argument("--output-dir", default="outputs", help="Directory for logs and the report.")
    parser.add_argument("--algorithm", choices=["bully", "ring", "all"], default="all")
    parser.add_argument("--initiator", type=int, choices=[1, 9], help="Choose a single initiator scenario.")
    args = parser.parse_args()

    if args.initiator and args.algorithm != "all":
        scenarios = [(args.algorithm, args.initiator)]
    else:
        scenarios = [
            ("bully", 9),
            ("bully", 1),
            ("ring", 9),
            ("ring", 1),
        ]
        if args.algorithm != "all":
            scenarios = [(args.algorithm, 9), (args.algorithm, 1)]

    results: List[ScenarioResult] = []
    try:
        for algorithm, initiator in scenarios:
            result = run_scenario(algorithm, initiator, args.output_dir)
            results.append(result)
            print(f"{format_scenario_title(algorithm, initiator)}")
            print(f"Leader: Node {result.leader}")
            print(f"Messages: {result.messages}")
            print(f"Hops: {result.hops}")
            print(f"Simulated Time: {result.simulated_time:.3f}s")
            print("Logs:")
            for line in result.logs:
                print(f"  {line}")
            print()
    except KeyboardInterrupt:
        print("\nExecution interrupted by user. Cleaning up and writing partial outputs...")

    write_outputs(results, args.output_dir)


if __name__ == "__main__":
    main()
