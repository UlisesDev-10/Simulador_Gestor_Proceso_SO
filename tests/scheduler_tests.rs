//! Pruebas de integración para el planificador (`core::scheduler`) y la orquestación en `Simulator`.

use simulador_gestor_procesos::core::process::{ExitReason, Pcb, ProcessState};
use simulador_gestor_procesos::core::scheduler::{Algorithm, Scheduler};
use simulador_gestor_procesos::core::{ProcessSpec, StepOutcome};
use simulador_gestor_procesos::ui::cli::parse_batch_specs;
use simulador_gestor_procesos::Simulator;

#[test]
fn scheduler_fcfs_respeta_orden_de_llegada() {
    let mut scheduler = Scheduler::new(Algorithm::Fcfs);
    scheduler.enqueue(Pcb::new("p1", 5, 30, 128));
    scheduler.enqueue(Pcb::new("p2", 0, 5, 128));
    scheduler.enqueue(Pcb::new("p3", 2, 10, 128));

    assert_eq!(scheduler.next_process().unwrap().name, "p1");
    assert_eq!(scheduler.next_process().unwrap().name, "p2");
    assert_eq!(scheduler.next_process().unwrap().name, "p3");
    assert!(scheduler.next_process().is_none());
}

#[test]
fn scheduler_sjf_selecciona_rafaga_mas_corta() {
    let mut scheduler = Scheduler::new(Algorithm::Sjf);
    scheduler.enqueue(Pcb::new("compilador", 1, 40, 512));
    scheduler.enqueue(Pcb::new("editor", 2, 12, 256));
    scheduler.enqueue(Pcb::new("servidor_web", 0, 8, 128));

    assert_eq!(scheduler.next_process().unwrap().name, "servidor_web");
    assert_eq!(scheduler.next_process().unwrap().name, "editor");
    assert_eq!(scheduler.next_process().unwrap().name, "compilador");
}

#[test]
fn scheduler_priority_selecciona_menor_numero_como_mayor_prioridad() {
    let mut scheduler = Scheduler::new(Algorithm::Priority);
    scheduler.enqueue(Pcb::new("baja", 5, 10, 64));
    scheduler.enqueue(Pcb::new("critica", 0, 30, 64));
    scheduler.enqueue(Pcb::new("media", 2, 20, 64));

    assert_eq!(scheduler.next_process().unwrap().name, "critica");
    assert_eq!(scheduler.next_process().unwrap().name, "media");
    assert_eq!(scheduler.next_process().unwrap().name, "baja");
}

#[test]
fn simulator_round_robin_aplica_quantum_y_completa_procesos() {
    let mut sim = Simulator::new(Algorithm::RoundRobin { quantum: 4 });
    let p1 = sim.create_process("p1", 1, 9, 128).unwrap();
    let p2 = sim.create_process("p2", 2, 3, 128).unwrap();

    // Paso 1: p1 ejecuta 4ms (restan 5ms) y vuelve a Listo.
    assert_eq!(
        sim.step().unwrap(),
        StepOutcome::Preempted {
            pid: p1,
            name: "p1".to_string(),
            used_ms: 4,
            remaining_ms: 5,
        }
    );

    // Paso 2: p2 ejecuta 3ms y termina normalmente.
    assert_eq!(
        sim.step().unwrap(),
        StepOutcome::Completed {
            pid: p2,
            name: "p2".to_string(),
            used_ms: 3,
            total_cpu_used_ms: 3,
        }
    );

    // Pasos 3 y 4: p1 ejecuta 4ms (resta 1ms) y luego 1ms hasta terminar.
    let outcomes = sim.run_all().unwrap();
    assert_eq!(outcomes.len(), 2);
    assert!(matches!(outcomes[0], StepOutcome::Preempted { pid, remaining_ms: 1, .. } if pid == p1));
    assert!(matches!(outcomes[1], StepOutcome::Completed { pid, total_cpu_used_ms: 9, .. } if pid == p1));

    assert_eq!(sim.terminated.len(), 2);
    assert_eq!(sim.resource_snapshot().cpu_cores_free, 1);
    assert_eq!(sim.resource_snapshot().memory_free_mb, 4096);
}

#[test]
fn simulator_cambio_de_algoritmo_a_sjf_reordena_cola_y_redespacha() {
    let mut sim = Simulator::new(Algorithm::RoundRobin { quantum: 4 });
    let editor = sim.create_process("editor", 2, 12, 256).unwrap();
    let compilador = sim.create_process("compilador", 1, 40, 512).unwrap();
    let servidor = sim.create_process("servidor_web", 0, 8, 128).unwrap();

    assert_eq!(sim.dispatch_next().unwrap(), Some(editor));
    assert_eq!(sim.running.as_ref().unwrap().pid, editor);

    sim.change_algorithm(Algorithm::Sjf);

    // Con SJF activo, servidor_web (8ms) pasa a ejecutarse y la cola queda editor (12ms) -> compilador (40ms).
    assert_eq!(sim.running.as_ref().unwrap().pid, servidor);
    let ordered: Vec<u32> = sim
        .scheduler
        .ordered_ready_queue()
        .iter()
        .map(|p| p.pid)
        .collect();
    assert_eq!(ordered, vec![editor, compilador]);
}

#[test]
fn simulator_suspender_reanudar_y_terminar_con_causas() {
    let mut sim = Simulator::new(Algorithm::Fcfs);
    let p1 = sim.create_process("servicio", 1, 20, 256).unwrap();
    let p2 = sim.create_process("backup", 2, 15, 512).unwrap();

    sim.dispatch_next().unwrap();
    assert_eq!(sim.resource_snapshot().cpu_cores_free, 0);

    // Suspender proceso en ejecución libera CPU pero conserva memoria.
    sim.suspend_process(p1).unwrap();
    assert!(sim.running.is_none());
    assert_eq!(sim.find_process(p1).unwrap().state, ProcessState::Waiting);
    assert_eq!(sim.resource_snapshot().cpu_cores_free, 1);
    assert_eq!(sim.resource_snapshot().memory_free_mb, 4096 - 256 - 512);

    // Reanudar vuelve el proceso a Ready.
    sim.resume_process(p1).unwrap();
    assert_eq!(sim.find_process(p1).unwrap().state, ProcessState::Ready);

    // Terminación forzada por usuario e interbloqueo libera todos sus recursos.
    sim.terminate(p1, ExitReason::UserKill).unwrap();
    sim.terminate(p2, ExitReason::Deadlock).unwrap();

    assert_eq!(sim.find_process(p1).unwrap().exit_reason, Some(ExitReason::UserKill));
    assert_eq!(sim.find_process(p2).unwrap().exit_reason, Some(ExitReason::Deadlock));
    assert_eq!(sim.resource_snapshot().cpu_cores_free, 1);
    assert_eq!(sim.resource_snapshot().memory_free_mb, 4096);
    assert!(sim.logger.events().len() >= 8);
}

#[test]
fn simulator_creacion_por_lote_admite_validos_y_reporta_conflictos() {
    let mut sim = Simulator::new(Algorithm::Fcfs);
    let specs = parse_batch_specs("editor,2,12,512; compilador,1,20,1024; gigante,3,10,5000");
    assert_eq!(specs.len(), 3);

    let report = sim.create_process_batch(&specs);
    assert_eq!(report.created.len(), 2);
    assert_eq!(report.failed.len(), 1);
    assert_eq!(report.failed[0].0, "gigante");
    assert_eq!(sim.scheduler.len(), 2);
    assert_eq!(sim.resource_snapshot().memory_free_mb, 4096 - 512 - 1024);

    // También funciona con ProcessSpec directo.
    let extra = vec![ProcessSpec {
        name: "servidor".to_string(),
        priority: 0,
        cpu_burst: 8,
        mem_mb: 256,
    }];
    let report2 = sim.create_process_batch(&extra);
    assert_eq!(report2.created.len(), 1);
    assert_eq!(sim.scheduler.len(), 3);
}
