//! Interfaz de línea de comandos (CLI) interactiva del simulador.

use std::io::{self, BufRead, Write};

use crate::core::process::{ExitReason, Pcb};
use crate::core::resource::{BankerProcess, ResourcePool};
use crate::core::scheduler::Algorithm;
use crate::core::{ProcessSpec, Simulator, StepOutcome};
use crate::ipc::channel::{IpcChannel, Message};
use crate::ipc::semaphore::run_producer_consumer_demo;

/// Comandos disponibles en el menú interactivo de la CLI.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CliCommand {
    CreateProcess,
    ListProcesses,
    KillProcess,
    Resources,
    ShowLog,
    ChangeAlgorithm,
    SuspendResume,
    DispatchOrStep,
    IpcDemo,
    Exit,
}

/// Parsea la entrada del usuario a un [`CliCommand`].
pub fn parse_command(input: &str) -> Option<CliCommand> {
    match input.trim() {
        "1" => Some(CliCommand::CreateProcess),
        "2" => Some(CliCommand::ListProcesses),
        "3" => Some(CliCommand::KillProcess),
        "4" => Some(CliCommand::Resources),
        "5" => Some(CliCommand::ShowLog),
        "6" => Some(CliCommand::ChangeAlgorithm),
        "7" => Some(CliCommand::SuspendResume),
        "8" => Some(CliCommand::DispatchOrStep),
        "9" => Some(CliCommand::IpcDemo),
        "0" => Some(CliCommand::Exit),
        _ => None,
    }
}

/// Solicita al usuario seleccionar el algoritmo de planificación inicial al arrancar el simulador.
pub fn select_initial_algorithm() -> Algorithm {
    let stdin = io::stdin();
    let mut reader = stdin.lock();

    println!("=== Simulador de Gestor de Procesos ===");
    println!("Seleccione el algoritmo de planificación inicial:");
    prompt_algorithm(&mut reader).unwrap_or(Algorithm::RoundRobin { quantum: 4 })
}

/// Ejecuta el bucle del menú interactivo conectado al [`Simulator`].
pub fn run_menu(sim: &mut Simulator) {
    let stdin = io::stdin();
    let mut reader = stdin.lock();

    print_menu(sim);

    loop {
        let Some(line) = read_input(&mut reader, "> ") else {
            println!("\nEntrada finalizada. Saliendo...");
            break;
        };

        if line.is_empty() {
            continue;
        }

        match parse_command(&line) {
            Some(CliCommand::CreateProcess) => create_process_prompt(sim, &mut reader),
            Some(CliCommand::ListProcesses) => list_processes(sim),
            Some(CliCommand::KillProcess) => kill_process_prompt(sim, &mut reader),
            Some(CliCommand::Resources) => resources_prompt(sim, &mut reader),
            Some(CliCommand::ShowLog) => sim.logger.print_log(),
            Some(CliCommand::ChangeAlgorithm) => change_algorithm_prompt(sim, &mut reader),
            Some(CliCommand::SuspendResume) => suspend_resume_prompt(sim, &mut reader),
            Some(CliCommand::DispatchOrStep) => dispatch_or_step_prompt(sim, &mut reader),
            Some(CliCommand::IpcDemo) => ipc_demo_prompt(sim, &mut reader),
            Some(CliCommand::Exit) => {
                println!("Saliendo...");
                break;
            }
            None => {
                println!("Opción no válida. Escribe un número del 0 al 9.");
                print_menu(sim);
            }
        }
    }
}

fn print_menu(sim: &Simulator) {
    println!("\n=== Simulador de Gestor de Procesos ===");
    println!("  [1] Crear proceso (1 o lote)   [2] Listar procesos");
    println!("  [3] Terminar proceso           [4] Recursos / Banquero");
    println!("  [5] Ver log de eventos         [6] Cambiar algoritmo");
    println!("  [7] Suspender / Reanudar       [8] Despachar / Ejecutar CPU");
    println!("  [9] Demostración IPC           [0] Salir");
    println!("Algoritmo activo: {}", sim.scheduler.algorithm);
}

fn read_input<R: BufRead>(reader: &mut R, prompt: &str) -> Option<String> {
    print!("{prompt}");
    let _ = io::stdout().flush();
    let mut buf = String::new();
    match reader.read_line(&mut buf) {
        Ok(0) => None,
        Ok(_) => Some(buf.trim().to_string()),
        Err(_) => None,
    }
}

fn prompt_algorithm<R: BufRead>(reader: &mut R) -> Option<Algorithm> {
    println!("Algoritmos disponibles:");
    println!("  [1] FCFS          [2] SJF");
    println!("  [3] Round Robin   [4] Por prioridad");

    let choice = read_input(reader, "Seleccione (1-4) [3]: ")?;
    match choice.as_str() {
        "1" => Some(Algorithm::Fcfs),
        "2" => Some(Algorithm::Sjf),
        "4" => Some(Algorithm::Priority),
        "" | "3" => {
            let q_str = read_input(reader, "Quantum en ms [4]: ")?;
            let quantum = if q_str.is_empty() {
                4
            } else {
                q_str.parse::<u64>().unwrap_or(4).max(1)
            };
            Some(Algorithm::RoundRobin { quantum })
        }
        _ => {
            println!("Opción no válida. Usando Round Robin (quantum=4ms).");
            Some(Algorithm::RoundRobin { quantum: 4 })
        }
    }
}

fn create_process_prompt<R: BufRead>(sim: &mut Simulator, reader: &mut R) {
    println!("  [1] Crear 1 proceso manualmente");
    println!("  [2] Crear lote predefinido (editor, compilador, servidor_web)");
    println!("  [3] Crear lote automático de N procesos");
    println!("  [4] Crear lote desde texto (nombre,prio,rafaga,mem; ...)");
    let Some(mode) = read_input(reader, "Modo [1]: ") else {
        return;
    };

    match mode.as_str() {
        "" | "1" => create_single_process_prompt(sim, reader),
        "2" => {
            let specs = vec![
                ProcessSpec {
                    name: "editor".to_string(),
                    priority: 2,
                    cpu_burst: 12,
                    mem_mb: 256,
                },
                ProcessSpec {
                    name: "compilador".to_string(),
                    priority: 1,
                    cpu_burst: 40,
                    mem_mb: 512,
                },
                ProcessSpec {
                    name: "servidor_web".to_string(),
                    priority: 0,
                    cpu_burst: 8,
                    mem_mb: 128,
                },
            ];
            print_batch_report(sim.create_process_batch(&specs));
        }
        "3" => {
            let count = read_input(reader, "Cantidad de procesos a crear [3]: ")
                .and_then(|s| if s.is_empty() { Some(3) } else { s.parse::<usize>().ok() })
                .unwrap_or(3)
                .clamp(1, 50);
            let prefix = read_input(reader, "Prefijo de nombre [tarea]: ")
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| "tarea".to_string());
            let base_burst = read_input(reader, "Ráfaga CPU base en ms [10]: ")
                .and_then(|s| if s.is_empty() { Some(10) } else { s.parse::<u64>().ok() })
                .unwrap_or(10)
                .max(1);
            let mem_mb = read_input(reader, "Memoria por proceso en MB [256]: ")
                .and_then(|s| if s.is_empty() { Some(256) } else { s.parse::<u32>().ok() })
                .unwrap_or(256)
                .max(1);

            let specs: Vec<ProcessSpec> = (1..=count)
                .map(|i| ProcessSpec {
                    name: format!("{prefix}_{i}"),
                    priority: ((i - 1) % 10) as u8,
                    cpu_burst: base_burst + ((i as u64 - 1) * 4),
                    mem_mb,
                })
                .collect();
            print_batch_report(sim.create_process_batch(&specs));
        }
        "4" => {
            println!("Formato: nombre,prioridad,rafaga_ms,mem_mb separados por ';'");
            println!("Ejemplo: p1,1,10,256; p2,0,8,128; p3,2,20,512");
            let Some(raw) = read_input(reader, "Lote: ") else {
                return;
            };
            let specs = parse_batch_specs(&raw);
            if specs.is_empty() {
                println!("[ERROR] No se pudo leer ningún proceso válido con ese formato.");
                return;
            }
            print_batch_report(sim.create_process_batch(&specs));
        }
        _ => println!("[ERROR] Modo no válido."),
    }
}

fn create_single_process_prompt<R: BufRead>(sim: &mut Simulator, reader: &mut R) {
    let Some(name) = read_input(reader, "Nombre del proceso: ") else {
        return;
    };
    let Some(prio_str) = read_input(reader, "Prioridad (0-9, 0=máxima): ") else {
        return;
    };
    let Some(burst_str) = read_input(reader, "Ráfaga CPU (ms): ") else {
        return;
    };
    let Some(mem_str) = read_input(reader, "Memoria (MB): ") else {
        return;
    };

    let priority = match prio_str.parse::<u8>() {
        Ok(v) if v <= 9 => v,
        _ => {
            println!("[ERROR] Prioridad inválida (use un número entre 0 y 9).");
            return;
        }
    };
    let cpu_burst = match burst_str.parse::<u64>() {
        Ok(v) if v > 0 => v,
        _ => {
            println!("[ERROR] Ráfaga CPU inválida (debe ser un entero mayor que 0).");
            return;
        }
    };
    let mem_mb = match mem_str.parse::<u32>() {
        Ok(v) if v > 0 => v,
        _ => {
            println!("[ERROR] Memoria inválida (debe ser un entero mayor que 0).");
            return;
        }
    };

    match sim.create_process(&name, priority, cpu_burst, mem_mb) {
        Ok(pid) => println!(
            "[OK] Proceso creado — PID={pid} estado=Listo mem={mem_mb}MB"
        ),
        Err(err) => println!("[ERROR] {err}"),
    }
}

/// Parsea una cadena de lote con formato `nombre,prio,rafaga,mem; ...`.
pub fn parse_batch_specs(raw: &str) -> Vec<ProcessSpec> {
    let mut specs = Vec::new();
    for entry in raw.split(';') {
        let parts: Vec<&str> = entry.split(',').map(str::trim).collect();
        if parts.len() != 4 || parts[0].is_empty() {
            continue;
        }
        let (Ok(priority), Ok(cpu_burst), Ok(mem_mb)) = (
            parts[1].parse::<u8>(),
            parts[2].parse::<u64>(),
            parts[3].parse::<u32>(),
        ) else {
            continue;
        };
        if priority <= 9 && cpu_burst > 0 && mem_mb > 0 {
            specs.push(ProcessSpec {
                name: parts[0].to_string(),
                priority,
                cpu_burst,
                mem_mb,
            });
        }
    }
    specs
}

fn print_batch_report(report: crate::core::BatchCreateReport) {
    for (pid, name) in &report.created {
        println!("[OK] Lote: proceso creado — PID={pid} ({name}) estado=Listo");
    }
    for (name, err) in &report.failed {
        println!("[ERROR] Lote: '{name}' rechazado — {err}");
    }
    println!(
        "Resumen de lote: {} creados, {} rechazados.",
        report.created.len(),
        report.failed.len()
    );
}

fn list_processes(sim: &Simulator) {
    let border = "+------+------------------+------------+-----------+-------------+----------+-----+";
    println!("{border}");
    println!(
        "| {:<4} | {:<16} | {:<10} | {:<9} | {:<11} | {:<8} | {:<3} |",
        "PID", "Nombre", "Estado", "Prioridad", "Ráfaga", "Mem", "CPU"
    );
    println!("{border}");

    let active = sim.active_processes();
    if active.is_empty() {
        println!("| {:<79} |", "(No hay procesos activos)");
    } else {
        for pcb in &active {
            print_pcb_row(pcb);
        }
    }
    println!("{border}");

    let ready_ordered = sim.scheduler.ordered_ready_queue();
    println!("Cola de listos (orden {}):", sim.scheduler.algorithm);
    if ready_ordered.is_empty() {
        println!("  (vacía)");
    } else {
        let items: Vec<String> = ready_ordered
            .iter()
            .map(|p| format!("[{}] {} ({}ms, p={})", p.pid, p.name, p.remaining_burst, p.priority))
            .collect();
        println!("  {}", items.join(" -> "));
    }

    if !sim.waiting.is_empty() {
        let waiting_items: Vec<String> = sim
            .waiting
            .iter()
            .map(|p| format!("[{}] {}", p.pid, p.name))
            .collect();
        println!("Procesos suspendidos/esperando: {}", waiting_items.join(", "));
    }

    if !sim.terminated.is_empty() {
        println!("Procesos terminados ({}):", sim.terminated.len());
        for p in &sim.terminated {
            let cause = p
                .exit_reason
                .as_ref()
                .map(ToString::to_string)
                .unwrap_or_else(|| "-".to_string());
            println!(
                "  [PID={}] {} — Causa: {} (CPU usado: {} ms)",
                p.pid, p.name, cause, p.cpu_time_used
            );
        }
    }

    let snap = sim.resource_snapshot();
    println!(
        "CPU libre: {}/{} núcleos | Memoria libre: {} MB / {} MB",
        snap.cpu_cores_free,
        snap.total_cpu_cores(),
        snap.memory_free_mb,
        snap.total_memory_mb()
    );
}

fn print_pcb_row(pcb: &Pcb) {
    let burst_label = format!("{}/{} ms", pcb.remaining_burst, pcb.cpu_burst);
    let mem_label = format!("{} MB", pcb.allocated_mem_mb);
    println!(
        "| {:<4} | {:<16} | {:<10} | {:<9} | {:<11} | {:<8} | {:<3} |",
        pcb.pid,
        pcb.name,
        pcb.state.to_string(),
        pcb.priority,
        burst_label,
        mem_label,
        pcb.allocated_cpu
    );
}

fn kill_process_prompt<R: BufRead>(sim: &mut Simulator, reader: &mut R) {
    let Some(pid_str) = read_input(reader, "PID del proceso a terminar: ") else {
        return;
    };
    let Ok(pid) = pid_str.parse::<u32>() else {
        println!("[ERROR] PID inválido.");
        return;
    };

    println!("Causa de terminación:");
    println!("  [1] Usuario (forzada)   [2] Error");
    println!("  [3] Interbloqueo        [4] Normal (solo si está Ejecutando)");
    let Some(cause_str) = read_input(reader, "Seleccione causa [1]: ") else {
        return;
    };

    let reason = match cause_str.as_str() {
        "" | "1" => ExitReason::UserKill,
        "2" => {
            let detail = read_input(reader, "Detalle del error: ")
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| "Error de ejecución".to_string());
            ExitReason::Error(detail)
        }
        "3" => ExitReason::Deadlock,
        "4" => ExitReason::Normal,
        _ => {
            println!("[ERROR] Causa no válida.");
            return;
        }
    };

    match sim.terminate(pid, reason.clone()) {
        Ok(()) => println!("[OK] Proceso PID={pid} terminado ({reason}) y recursos liberados."),
        Err(err) => println!("[ERROR] {err}"),
    }
}

fn resources_prompt<R: BufRead>(sim: &mut Simulator, reader: &mut R) {
    let snap = sim.resource_snapshot();
    println!("=== Recursos del Sistema y Prevención de Interbloqueos (Banquero) ===");
    println!(
        "  CPU:     {} libres / {} totales ({} en uso)",
        snap.cpu_cores_free,
        snap.total_cpu_cores(),
        snap.cpu_cores_used()
    );
    println!(
        "  Memoria: {} MB libres / {} MB totales ({} MB en uso)",
        snap.memory_free_mb,
        snap.total_memory_mb(),
        snap.memory_used_mb()
    );
    let active = sim.active_processes();
    if !active.is_empty() {
        println!("  Asignación vs Demanda Máxima (Banquero):");
        for p in active {
            println!(
                "    PID={} ({}) -> Asignado: {} CPU, {} MB | Máximo: {} CPU, {} MB",
                p.pid, p.name, p.allocated_cpu, p.allocated_mem_mb, p.max_cpu, p.max_mem_mb
            );
        }
    }
    println!("Opciones:");
    println!("  [1] Solicitar recursos extra (con verificación del Banquero)");
    println!("  [2] Liberar recursos extra");
    println!("  [3] Declarar demanda máxima de un proceso (Banquero)");
    println!("  [4] Verificar estado seguro actual (Algoritmo del Banquero)");
    println!("  [5] Demostración automática del Algoritmo del Banquero");
    println!("  [Enter] Volver");

    let Some(opt) = read_input(reader, "Subopción: ") else {
        return;
    };
    if opt.is_empty() {
        return;
    }

    match opt.as_str() {
        "4" => match sim.check_deadlock_safety() {
            Ok(seq) => println!("[OK] Estado SEGURO (sin interbloqueo). Secuencia segura de PIDs: {seq:?}"),
            Err(err) => println!("[ALERTA] {err}"),
        },
        "5" => run_banker_demo(sim),
        "1" | "2" | "3" => {
            let Some(pid_str) = read_input(reader, "PID del proceso activo: ") else {
                return;
            };
            let Ok(pid) = pid_str.parse::<u32>() else {
                println!("[ERROR] PID inválido.");
                return;
            };
            let cpu = read_input(reader, "Núcleos CPU [0]: ")
                .and_then(|s| if s.is_empty() { Some(0) } else { s.parse::<u8>().ok() })
                .unwrap_or(0);
            let mem = read_input(reader, "Memoria en MB [0]: ")
                .and_then(|s| if s.is_empty() { Some(0) } else { s.parse::<u32>().ok() })
                .unwrap_or(0);

            match opt.as_str() {
                "1" => {
                    // Si el proceso no había declarado demanda máxima suficiente, pregunta si usar verificación directa o Banquero.
                    match sim.request_resources_safe(pid, cpu, mem) {
                        Ok(seq) => println!(
                            "[OK] Banquero APROBADO (+{cpu} CPU, +{mem} MB para PID={pid}). Secuencia segura: {seq:?}"
                        ),
                        Err(err) => println!("[ERROR] {err}"),
                    }
                }
                "2" => match sim.release_extra_resources(pid, cpu, mem) {
                    Ok(()) => println!("[OK] Recursos liberados de PID={pid}: -{cpu} CPU, -{mem} MB."),
                    Err(err) => println!("[ERROR] {err}"),
                },
                "3" => {
                    let max_cpu = cpu.max(1);
                    match sim.set_process_max_demand(pid, max_cpu, mem) {
                        Ok(()) => println!(
                            "[OK] Demanda máxima actualizada para PID={pid}: {max_cpu} CPU, {mem} MB."
                        ),
                        Err(err) => println!("[ERROR] {err}"),
                    }
                }
                _ => {}
            }
        }
        _ => println!("[ERROR] Subopción no válida."),
    }
}

fn run_banker_demo(sim: &mut Simulator) {
    println!("\n=== Demostración del Algoritmo del Banquero (4096 MB RAM, 1 CPU) ===");
    let mut pool = ResourcePool::new();
    pool.request(0, 2000).unwrap();
    let procs = vec![
        BankerProcess {
            pid: 101,
            allocated_cpu: 0,
            allocated_mem_mb: 1000,
            max_cpu: 1,
            max_mem_mb: 3500, // necesita 2500 MB más
        },
        BankerProcess {
            pid: 102,
            allocated_cpu: 0,
            allocated_mem_mb: 1000,
            max_cpu: 1,
            max_mem_mb: 2500, // necesita 1500 MB más
        },
    ];
    println!("Estado inicial: disponibles = 1 CPU, {} MB libres", pool.memory_free_mb);
    println!("  PID=101 -> Asignado: 1000 MB | Máximo: 3500 MB (Necesidad: 2500 MB)");
    println!("  PID=102 -> Asignado: 1000 MB | Máximo: 2500 MB (Necesidad: 1500 MB)");

    match pool.check_safe_state(&procs) {
        Ok(seq) => println!("1) Verificación inicial: ESTADO SEGURO -> secuencia {seq:?}"),
        Err(err) => println!("1) Verificación inicial: {err}"),
    }

    println!("2) PID=101 solicita +700 MB (quedarían 1396 MB libres, ninguno alcanza su máximo):");
    match pool.evaluate_banker_request(&procs, 101, 0, 700) {
        Ok(seq) => println!("   APROBADO -> {seq:?}"),
        Err(err) => println!("   [BLOQUEADO] {err}"),
    }

    println!("3) PID=102 solicita +700 MB (quedarían 1396 MB libres, PID=102 solo necesita 800 MB más):");
    match pool.evaluate_banker_request(&procs, 102, 0, 700) {
        Ok(seq) => println!("   [APROBADO] Estado SEGURO -> secuencia {seq:?}"),
        Err(err) => println!("   {err}"),
    }

    sim.logger.log_event(
        None,
        None,
        "Demo Banquero ejecutada (estado seguro vs prevención de interbloqueo)",
    );
}

fn change_algorithm_prompt<R: BufRead>(sim: &mut Simulator, reader: &mut R) {
    if let Some(algo) = prompt_algorithm(reader) {
        sim.change_algorithm(algo);
        println!("[OK] Algoritmo cambiado a: {}", sim.scheduler.algorithm);
    }
}

fn suspend_resume_prompt<R: BufRead>(sim: &mut Simulator, reader: &mut R) {
    println!("  [1] Suspender proceso (Running/Ready -> Waiting)");
    println!("  [2] Reanudar proceso  (Waiting -> Ready)");
    let Some(opt) = read_input(reader, "Seleccione (1-2): ") else {
        return;
    };
    let Some(pid_str) = read_input(reader, "PID del proceso: ") else {
        return;
    };
    let Ok(pid) = pid_str.parse::<u32>() else {
        println!("[ERROR] PID inválido.");
        return;
    };

    match opt.as_str() {
        "1" => match sim.suspend_process(pid) {
            Ok(()) => println!("[OK] Proceso PID={pid} suspendido (Esperando)."),
            Err(err) => println!("[ERROR] {err}"),
        },
        "2" => match sim.resume_process(pid) {
            Ok(()) => println!("[OK] Proceso PID={pid} reanudado (Listo)."),
            Err(err) => println!("[ERROR] {err}"),
        },
        _ => println!("[ERROR] Opción no válida."),
    }
}

fn dispatch_or_step_prompt<R: BufRead>(sim: &mut Simulator, reader: &mut R) {
    println!("  [1] Despachar siguiente proceso a CPU");
    println!("  [2] Ejecutar 1 paso de planificación (quantum / ráfaga)");
    println!("  [3] Ejecutar todos los procesos hasta vaciar la cola");
    let Some(opt) = read_input(reader, "Seleccione (1-3): ") else {
        return;
    };

    match opt.as_str() {
        "1" => match sim.dispatch_next() {
            Ok(Some(pid)) => println!("[OK] Proceso PID={pid} despachado a CPU."),
            Ok(None) => println!("[INFO] No hay procesos en la cola de listos."),
            Err(err) => println!("[ERROR] {err}"),
        },
        "2" => match sim.step() {
            Ok(StepOutcome::Idle) => println!("[INFO] Sin procesos para ejecutar."),
            Ok(StepOutcome::Preempted {
                pid,
                name,
                used_ms,
                remaining_ms,
            }) => println!(
                "[OK] PID={pid} ({name}) ejecutó {used_ms}ms -> Quantum expirado (restante: {remaining_ms}ms)."
            ),
            Ok(StepOutcome::Completed {
                pid,
                name,
                total_cpu_used_ms,
                ..
            }) => println!(
                "[OK] PID={pid} ({name}) completó su ejecución ({total_cpu_used_ms}ms) y liberó recursos."
            ),
            Err(err) => println!("[ERROR] {err}"),
        },
        "3" => match sim.run_all() {
            Ok(outcomes) => {
                if outcomes.is_empty() {
                    println!("[INFO] Sin procesos para ejecutar.");
                } else {
                    for outcome in outcomes {
                        match outcome {
                            StepOutcome::Preempted {
                                pid,
                                name,
                                used_ms,
                                remaining_ms,
                            } => println!(
                                "  -> PID={pid} ({name}) ejecutó {used_ms}ms, reencolado (restante: {remaining_ms}ms)"
                            ),
                            StepOutcome::Completed {
                                pid,
                                name,
                                total_cpu_used_ms,
                                ..
                            } => println!(
                                "  -> PID={pid} ({name}) TERMINADO Normal ({total_cpu_used_ms}ms usados)"
                            ),
                            StepOutcome::Idle => {}
                        }
                    }
                    println!("[OK] Todos los procesos listos han finalizado.");
                }
            }
            Err(err) => println!("[ERROR] {err}"),
        },
        _ => println!("[ERROR] Opción no válida."),
    }
}

fn ipc_demo_prompt<R: BufRead>(sim: &mut Simulator, reader: &mut R) {
    println!("  [1] Caso Productor-Consumidor (semáforos + Mutex + mpsc)");
    println!("  [2] Envío/recepción de mensaje entre procesos (IpcChannel mpsc)");
    let Some(opt) = read_input(reader, "Seleccione (1-2): ") else {
        return;
    };

    match opt.as_str() {
        "1" => {
            let report = run_producer_consumer_demo(3, 2, 1, 20, true);
            sim.logger.log_event(
                None,
                None,
                format!(
                    "Demo IPC Productor-Consumidor ({}/{} ítems, cap={})",
                    report.produced_count, report.consumed_count, report.capacity
                ),
            );
        }
        "2" => {
            let from_pid = read_input(reader, "PID emisor [1]: ")
                .and_then(|s| if s.is_empty() { Some(1) } else { s.parse::<u32>().ok() })
                .unwrap_or(1);
            let to_pid = read_input(reader, "PID receptor [2]: ")
                .and_then(|s| if s.is_empty() { Some(2) } else { s.parse::<u32>().ok() })
                .unwrap_or(2);
            let payload = read_input(reader, "Contenido del mensaje: ")
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| "Hola desde IPC mpsc".to_string());

            let chan = IpcChannel::new();
            let sender = chan.sender();
            sender
                .send(Message::new(from_pid, Some(to_pid), payload))
                .expect("el receptor sigue activo");
            if let Ok(received) = chan.recv() {
                println!(
                    "[IPC] Mensaje entregado: PID={} -> PID={:?} | \"{}\"",
                    received.from_pid, received.to_pid, received.payload
                );
                sim.logger.log_event(
                    Some(received.from_pid),
                    None,
                    format!(
                        "IPC mpsc -> PID={:?}: \"{}\"",
                        received.to_pid, received.payload
                    ),
                );
            }
        }
        _ => println!("[ERROR] Opción no válida."),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_command_reconoce_todas_las_opciones() {
        assert_eq!(parse_command("1"), Some(CliCommand::CreateProcess));
        assert_eq!(parse_command("2"), Some(CliCommand::ListProcesses));
        assert_eq!(parse_command("3"), Some(CliCommand::KillProcess));
        assert_eq!(parse_command("4"), Some(CliCommand::Resources));
        assert_eq!(parse_command("5"), Some(CliCommand::ShowLog));
        assert_eq!(parse_command("6"), Some(CliCommand::ChangeAlgorithm));
        assert_eq!(parse_command("7"), Some(CliCommand::SuspendResume));
        assert_eq!(parse_command("8"), Some(CliCommand::DispatchOrStep));
        assert_eq!(parse_command("9"), Some(CliCommand::IpcDemo));
        assert_eq!(parse_command("0"), Some(CliCommand::Exit));
        assert_eq!(parse_command("99"), None);
    }
}
