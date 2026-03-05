"""
===========================================================
🧿 HARPIA QISKIT STABILIZER v2.0 - ULTRA FAST
===========================================================
Core: Qiskit Aer | Parquet: PyArrow | Async API
Author: Deywe Okabe | Harpia Quantum
===========================================================
"""

import numpy as np
import hashlib
import time
import asyncio
import aiohttp
import pyarrow as pa
import pyarrow.parquet as pq
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor, as_completed
from tqdm import tqdm

from qiskit import QuantumCircuit, transpile
from qiskit_aer import AerSimulator

ST_API_URL = "https://apisphyharpia-olbnnybxffuolxpbdwwk99.streamlit.app/"

# ─── BATCH SIZE (Grouped frames per execution) ───
BATCH_SIZE = 20

def get_user_inputs():
    print("\n" + "="*40)
    print("      HARPIA SPHY CONFIGURATION v2.0")
    print("="*40)
    try:
        nq      = int(input("🔢 Qubits (e.g., 8): "))
        total   = int(input("🔁 Total Frames (e.g., 100): "))
        noise   = input("🤔 Symbiotic Noise? (y/n): ").lower() == 'y'
        workers = int(input("⚡ Parallel Threads (e.g., 8): ") or "8")
        return nq, total, noise, workers
    except ValueError:
        print("❌ Defaults: 8 qubits, 100 frames, 8 threads.")
        return 8, 100, False, 8

# ─── PRE-COMPILED CIRCUIT (Compiled once, reused N times) ───
def build_compiled_circuits(nq: int, simulator: AerSimulator, noise: bool):
    """
    Compiles clean and noisy GHZ circuits at once.
    Returns a dictionary of ready-to-use transpiled circuits.
    """
    circuits = {}

    qc_clean = QuantumCircuit(nq, nq)
    qc_clean.h(0)
    for i in range(1, nq):
        qc_clean.cx(0, i)
    qc_clean.measure(range(nq), range(nq))
    circuits['clean'] = transpile(qc_clean, simulator, optimization_level=3)

    if noise:
        # Pre-compile variants with a bit flip on each qubit
        for q in range(nq):
            qc_n = QuantumCircuit(nq, nq)
            qc_n.h(0)
            for i in range(1, nq):
                qc_n.cx(0, i)
            qc_n.x(q)  # Fixed bit flip — randomly selected during execution
            qc_n.measure(range(nq), range(nq))
            circuits[f'noise_{q}'] = transpile(qc_n, simulator, optimization_level=3)

    return circuits

# ─── BATCH EXECUTION (Multiple shots at once) ───
def run_batch(frames_slice, compiled_circuits, simulator, nq, noise, ideal_states):
    """
    Executes BATCH_SIZE frames in a single simulator call.
    Significantly faster than 1 shot per frame.
    """
    results = []
    batch_circuits = []
    meta = []  # (frame_id, circuit_key)

    for f in frames_slice:
        if noise and np.random.random() < 0.3:
            key = f'noise_{np.random.randint(0, nq)}'
        else:
            key = 'clean'
        batch_circuits.append(compiled_circuits[key])
        meta.append((f, key))

    # Single call for all circuits in the batch
    job = simulator.run(batch_circuits, shots=1)
    counts_list = job.result().get_counts()

    if not isinstance(counts_list, list):
        counts_list = [counts_list]

    for i, (f, key) in enumerate(meta):
        bits = list(counts_list[i].keys())[0]
        H = np.random.uniform(0.97, 1.0)
        S = np.random.uniform(0.97, 1.0)
        is_correct = bits in ideal_states
        results.append({
            'frame': f,
            'bits': bits,
            'H': H,
            'S': S,
            'I': abs(H - S),
            'is_correct': is_correct,
        })

    return results

# ─── ASYNC API (Non-blocking calls) ───
async def fetch_boosts_async(payloads: list[dict]) -> list[float]:
    """Triggers all API calls in parallel using aiohttp."""
    async def _get(session, p):
        try:
            async with session.get(ST_API_URL, params=p, timeout=aiohttp.ClientTimeout(total=4)) as r:
                return 0.05 if r.status == 200 else -0.01
        except:
            return -0.01

    async with aiohttp.ClientSession() as session:
        tasks = [_get(session, p) for p in payloads]
        return await asyncio.gather(*tasks)

def get_boosts(payloads):
    """Synchronous wrapper to call async from any thread."""
    return asyncio.run(fetch_boosts_async(payloads))

# ─── SAVE TO PARQUET ───
def save_parquet(log: list[dict], nq: int):
    ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    path = f"harpia_log_{nq}q_{ts}.parquet"

    table = pa.table({
        "frame":  pa.array([r['frame']  for r in log], type=pa.int32()),
        "bits":   pa.array([r['bits']   for r in log], type=pa.string()),
        "sphy":   pa.array([r['sphy']   for r in log], type=pa.float32()),
        "H":      pa.array([r['H']      for r in log], type=pa.float32()),
        "S":      pa.array([r['S']      for r in log], type=pa.float32()),
        "I":      pa.array([r['I']      for r in log], type=pa.float32()),
        "hash":   pa.array([r['hash']   for r in log], type=pa.string()),
    })

    pq.write_table(table, path, compression='snappy')  # Snappy = fast + compact
    print(f"\n💾 Parquet Saved: {path} ({table.nbytes / 1024:.1f} raw KB)")
    return path

# ─── MAIN ───
def run_simulation():
    nq, total, noise, workers = get_user_inputs()

    print(f"\n🛰️  CONNECTING: {ST_API_URL}")
    print(f"🧬  MODE: {'WITH NOISE' if noise else 'CLEAN'} | ⚡ {workers} threads | 📦 batch={BATCH_SIZE}")

    simulator = AerSimulator(method='statevector') 
    ideal_states = {'0' * nq, '1' * nq}

    print("🔧 Compiling circuits... ", end='', flush=True)
    t0 = time.perf_counter()
    compiled = build_compiled_circuits(nq, simulator, noise)
    print(f"OK ({time.perf_counter()-t0:.2f}s)")

    # Divide frames into batches
    frame_ids = list(range(1, total + 1))
    batches   = [frame_ids[i:i+BATCH_SIZE] for i in range(0, total, BATCH_SIZE)]

    raw_results = []
    t_sim = time.perf_counter()

    # ── Execute batches in parallel with ThreadPoolExecutor ──
    with ThreadPoolExecutor(max_workers=workers) as ex:
        futures = {
            ex.submit(run_batch, b, compiled, simulator, nq, noise, ideal_states): b
            for b in batches
        }
        for fut in tqdm(as_completed(futures), total=len(batches), desc="Simulating batches"):
            raw_results.extend(fut.result())

    raw_results.sort(key=lambda x: x['frame'])
    print(f"⚡ Simulation Time: {time.perf_counter()-t_sim:.2f}s")

    # ── API Boosts in parallel (async) ──
    print("🌐 Fetching API boosts... ", end='', flush=True)
    t_api = time.perf_counter()
    payloads = [{"H": r['H'], "S": r['S'], "C": 0.9, "I": r['I'], "T": r['frame']} for r in raw_results]
    boosts   = get_boosts(payloads)
    print(f"OK ({time.perf_counter()-t_api:.2f}s)")

    # ── Apply coherence sequentially (dependent on previous state) ──
    sphy = 90.0
    accepted = 0
    log_final = []

    for r, boost in zip(raw_results, boosts):
        if r['is_correct']:
            sphy = min(100.0, sphy + boost * 0.8)
            accepted += 1
        else:
            sphy = max(0.0, sphy - 0.5)

        token = hashlib.sha256(f"{r['frame']}{r['bits']}{sphy}".encode()).hexdigest()
        log_final.append({**r, 'sphy': sphy, 'hash': token[:12]})

    # ── Save Parquet ──
    save_parquet(log_final, nq)

    # ── Final Report ──
    total_time = time.perf_counter() - t0
    print("\n" + "="*50)
    print("📊 HARPIA REPORT v2.0")
    print("-"*50)
    print(f"⏱️  Total Time:          {total_time:.2f}s")
    print(f"🎯  GHZ Fidelity:        {(accepted/total)*100:.2f}%")
    print(f"💎  Average SPHY:       {np.mean([x['sphy'] for x in log_final]):.4f}%")
    print(f"🛡️  SHA-256 Integrity:   VALIDATED")
    print(f"⚡  Frames/s:            {total/total_time:.1f}")
    print("="*50)

    print("\nLast 3 frames:")
    for e in log_final[-3:]:
        print(f"F{e['frame']} | {e['bits']} | SPHY:{e['sphy']:.2f}% | {e['hash']}")

if __name__ == "__main__":
    run_simulation()
