//! Benchmark sin dependencias externas comparando los 4 algoritmos de planificación.

use std::time::Instant;

use simulador_gestor_procesos::core::process::Pcb;
use simulador_gestor_procesos::core::scheduler::{Algorithm, Scheduler};

fn bench_algorithm(label: &str, algorithm: Algorithm, count: usize) {
    let start = Instant::now();
    let mut scheduler = Scheduler::new(algorithm);
    for i in 0..count {
        scheduler.enqueue(Pcb::new(
            &format!("proc_{i}"),
            (i % 10) as u8,
            ((i % 50) + 1) as u64,
            64,
        ));
    }
    let mut dispatched = 0usize;
    while scheduler.next_process().is_some() {
        dispatched += 1;
    }
    println!(
        "{label:<28} | {dispatched} procesos | {:?}",
        start.elapsed()
    );
}

fn main() {
    let n = 1_000;
    println!("=== Benchmark de Planificación ({n} procesos) ===");
    bench_algorithm("FCFS", Algorithm::Fcfs, n);
    bench_algorithm("SJF", Algorithm::Sjf, n);
    bench_algorithm("Round Robin (q=4ms)", Algorithm::RoundRobin { quantum: 4 }, n);
    bench_algorithm("Priority", Algorithm::Priority, n);
}
