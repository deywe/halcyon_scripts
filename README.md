
# 🧿 Harpia Qiskit Stabilizer v2.0

### **Quantum GHZ Simulation with Symbiotic Phase Stabilization (SPHY)**

**Harpia SPHY** is a high-performance quantum simulator designed to model **GHZ (Greenberger–Horne–Zeilinger)** states with an adaptive error-correction layer. Unlike standard probabilistic simulations, Harpia utilizes a **Deterministic Phase Framework** to stabilize quantum decoherence in real-time through an external API-driven feedback loop.

---

## 🚀 Key Features

* **Asynchronous SPHY API:** Integrated with a remote Streamlit Cloud engine to calculate adaptive phase modulation ($F_{opt}$).
* **Batch Processing:** Executes multiple quantum frames in a single simulator call for massive speed gains.
* **Parquet Data Engine:** Saves high-fidelity telemetry using **Apache Parquet**, ensuring compact and ultra-fast data storage.
* **SHA-256 Audit Trail:** Every frame is digitally signed to ensure the integrity of the quantum state history.
* **Symbiotic Noise Injection:** Simulates real-world hardware instabilities (bit flips) to test the robustness of the SPHY stabilization.

---

## 💻 Hardware Recommendations & Performance

The simulator utilizes the `qiskit-aer` statevector method, which is highly CPU and RAM intensive as the number of qubits increases.

| Qubits | Mode | RAM Requirement | Recommendation |
| --- | --- | --- | --- |
| **8 - 12** | **Standard** | < 4 GB | **Highly Recommended** for most users. |
| **16 - 20** | **Advanced** | 8 - 16 GB | Stable on modern mid-range hardware (e.g., i5/i7 10th Gen+). |
| **26 - 30** | **Ultra** | **32 GB+** | **Use with caution.** Memory consumption scales exponentially. |

> [!WARNING]
> Running **30 qubits** will consume at least **32 GB of RAM**. Attempting this on lower-spec hardware may lead to system instability or "Out of Memory" (OOM) errors.

---

## 🛠️ Installation

1. **Clone the repository:**
```bash
git clone https://github.com/your-username/harpia-sphy-v2.git
cd harpia-sphy-v2

```


2. **Create a virtual environment (Optional but recommended):**
```bash
python3 -m venv qiskit_env
source qiskit_env/bin/activate

```


3. **Install dependencies:**
```bash
pip install -r requirements.txt

```



---

## 🕹️ How to Use

Run the main script:

```bash
python3 sphy_v2_core.py

```

Follow the interactive prompts to:

1. Define the number of **Qubits**.
2. Set the total number of **Simulation Frames**.
3. Enable or disable **Symbiotic Noise**.
4. Set the number of **Parallel Threads** (to match your CPU cores).

---

## 📊 Outputs

* **Terminal Telemetry:** Real-time reporting on GHZ Fidelity, Average Syntropy (SPHY %), and Frames Per Second (FPS).
* **Audit Log:** A `.parquet` file containing the full quantum trajectory, ready for deep data analysis.

---

**Author:** Deywe Okabe | *Harpia Quantum Deeptech* **Core:** Qiskit Aer & Symbiotic AI
