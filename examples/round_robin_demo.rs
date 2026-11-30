//! Ejemplo demostrativo de planificación Round Robin (quantum = 4 ms) y cambio a SJF.

use simulador_gestor_procesos::core::scheduler::Algorithm;
use simulador_gestor_procesos::core::StepOutcome;
use simulador_gestor_procesos::Simulator;

fn main() {
    let mut sim = Simulator::new(Algorithm::RoundRobin { quantum: 4 });

    println!("=== Demostración Round Robin (quantum = 4 ms) ===");
    sim.create_process("editor", 2, 12, 256).unwrap();
    sim.create_process("compilador", 1, 16, 512).unwrap();
    sim.create_process("servidor_web", 0, 8, 128).unwrap();

    println!("\nEjecutando pasos con Round Robin:");
    for paso in 1..=3 {
        match sim.step().unwrap() {
            StepOutcome::Preempted {
                pid,
                name,
                used_ms,
                remaining_ms,
            } => println!(
                "  Paso {paso}: PID={pid} ({name}) ejecutó {used_ms}ms -> reencolado (restante: {remaining_ms}ms)"
            ),
            StepOutcome::Completed {
                pid,
                name,
                total_cpu_used_ms,
                ..
            } => println!(
                "  Paso {paso}: PID={pid} ({name}) completado ({total_cpu_used_ms}ms)"
            ),
            StepOutcome::Idle => break,
        }
    }

    println!("\nCambiando algoritmo a SJF para finalizar los procesos restantes:");
    sim.change_algorithm(Algorithm::Sjf);
    for outcome in sim.run_all().unwrap() {
        if let StepOutcome::Completed {
            pid,
            name,
            total_cpu_used_ms,
            ..
        } = outcome
        {
            println!("  -> PID={pid} ({name}) terminado Normal ({total_cpu_used_ms}ms totales)");
        }
    }

    println!("\nLog cronológico de eventos:");
    sim.logger.print_log();
}
