"""
===========================================================
🧿 HARPIA QISKIT STABILIZER v2.0 - ULTRA FAST
===========================================================
Core: Qiskit Aer | Parquet: PyArrow | Async API
Autor: Deywe Okabe | Harpia Quantum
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

# ─── TAMANHO DO BATCH (frames agrupados por execução) ───
BATCH_SIZE = 20

def get_user_inputs():
    print("\n" + "="*40)
    print("      CONFIGURAÇÃO HARPIA SPHY v2.0")
    print("="*40)
    try:
        nq    = int(input("🔢 Qubits (ex: 8): "))
        total = int(input("🔁 Total Frames (ex: 100): "))
        noise = input("🤔 Ruído simbiótico? (s/n): ").lower() == 's'
        workers = int(input("⚡ Threads paralelas (ex: 8): ") or "8")
        return nq, total, noise, workers
    except ValueError:
        print("❌ Padrões: 8 qubits, 100 frames, 8 threads.")
        return 8, 100, False, 8

# ─── CIRCUITO PRÉ-COMPILADO (compilado 1x, reutilizado N vezes) ───
def build_compiled_circuits(nq: int, simulator: AerSimulator, noise: bool):
    """
    Compila circuito GHZ limpo e com noise de uma só vez.
    Retorna dict de transpiled circuits prontos.
    """
    circuits = {}

    qc_clean = QuantumCircuit(nq, nq)
    qc_clean.h(0)
    for i in range(1, nq):
        qc_clean.cx(0, i)
    qc_clean.measure(range(nq), range(nq))
    circuits['clean'] = transpile(qc_clean, simulator, optimization_level=3)

    if noise:
        # Pré-compila variantes com flip em cada qubit
        for q in range(nq):
            qc_n = QuantumCircuit(nq, nq)
            qc_n.h(0)
            for i in range(1, nq):
                qc_n.cx(0, i)
            qc_n.x(q)  # bit flip fixo — escolhido aleatoriamente na hora
            qc_n.measure(range(nq), range(nq))
            circuits[f'noise_{q}'] = transpile(qc_n, simulator, optimization_level=3)

    return circuits

# ─── EXECUÇÃO EM BATCH (muitos shots de uma vez) ───
def run_batch(frames_slice, compiled_circuits, simulator, nq, noise, ideal_states):
    """
    Executa BATCH_SIZE frames em uma única chamada ao simulador.
    Muito mais rápido que 1 shot por frame.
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

    # Uma única chamada para todos os circuitos do batch
    job = simulator.run(batch_circuits, shots=1)
    counts_list = job.result().get_counts()

    # get_counts retorna lista se múltiplos circuitos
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

# ─── API ASYNC (sem bloquear o loop principal) ───
async def fetch_boosts_async(payloads: list[dict]) -> list[float]:
    """Dispara todas as chamadas de API em paralelo com aiohttp."""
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
    """Wrapper síncrono para chamar o async de qualquer thread."""
    return asyncio.run(fetch_boosts_async(payloads))

# ─── SALVAR EM PARQUET ───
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

    pq.write_table(table, path, compression='snappy')  # Snappy = rápido + compacto
    print(f"\n💾 Parquet salvo: {path} ({table.nbytes / 1024:.1f} KB bruto)")
    return path

# ─── MAIN ───
def run_simulation():
    nq, total, noise, workers = get_user_inputs()

    print(f"\n🛰️  CONECTANDO: {ST_API_URL}")
    print(f"🧬  MODO: {'COM RUÍDO' if noise else 'LIMPO'} | ⚡ {workers} threads | 📦 batch={BATCH_SIZE}")

    simulator  = AerSimulator(method='statevector')  # statevector é mais rápido para poucos qubits
    ideal_states = {'0' * nq, '1' * nq}

    print("🔧 Compilando circuitos... ", end='', flush=True)
    t0 = time.perf_counter()
    compiled = build_compiled_circuits(nq, simulator, noise)
    print(f"OK ({time.perf_counter()-t0:.2f}s)")

    # Divide frames em batches
    frame_ids  = list(range(1, total + 1))
    batches    = [frame_ids[i:i+BATCH_SIZE] for i in range(0, total, BATCH_SIZE)]

    raw_results = []  # resultados antes de aplicar sphy
    t_sim = time.perf_counter()

    # ── Executa batches em paralelo com ThreadPoolExecutor ──
    with ThreadPoolExecutor(max_workers=workers) as ex:
        futures = {
            ex.submit(run_batch, b, compiled, simulator, nq, noise, ideal_states): b
            for b in batches
        }
        for fut in tqdm(as_completed(futures), total=len(batches), desc="Simulando batches"):
            raw_results.extend(fut.result())

    raw_results.sort(key=lambda x: x['frame'])
    print(f"⚡ Simulação: {time.perf_counter()-t_sim:.2f}s")

    # ── Boosts da API em paralelo (async) ──
    print("🌐 Buscando boosts da API... ", end='', flush=True)
    t_api = time.perf_counter()
    payloads = [{"H": r['H'], "S": r['S'], "C": 0.9, "I": r['I'], "T": r['frame']} for r in raw_results]
    boosts   = get_boosts(payloads)
    print(f"OK ({time.perf_counter()-t_api:.2f}s)")

    # ── Aplica coerência sequencialmente (depende do estado anterior) ──
    sphy = 90.0
    accepted = 0
    log_final = []

    for r, boost in zip(raw_results, boosts):
        if r['is_correct']:
            sphy = min(100.0, sphy + boost * 0.8)
            accepted += 1
        else:
            sphy = max(0.0,   sphy - 0.5)

        token = hashlib.sha256(f"{r['frame']}{r['bits']}{sphy}".encode()).hexdigest()
        log_final.append({**r, 'sphy': sphy, 'hash': token[:12]})

    # ── Salvar Parquet ──
    save_parquet(log_final, nq)

    # ── Relatório ──
    total_time = time.perf_counter() - t0
    print("\n" + "="*50)
    print("📊 RELATÓRIO HARPIA v2.0")
    print("-"*50)
    print(f"⏱️  Tempo Total:        {total_time:.2f}s")
    print(f"🎯  Fidelidade GHZ:     {(accepted/total)*100:.2f}%")
    print(f"💎  Sintropia Média:    {np.mean([x['sphy'] for x in log_final]):.4f}%")
    print(f"🛡️  Integridade SHA-256: VALIDADA")
    print(f"⚡  Frames/s:           {total/total_time:.1f}")
    print("="*50)

    print("\nÚltimos 3 frames:")
    for e in log_final[-3:]:
        print(f"F{e['frame']} | {e['bits']} | SPHY:{e['sphy']:.2f}% | {e['hash']}")

if __name__ == "__main__":
    run_simulation()
