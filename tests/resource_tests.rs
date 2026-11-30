//! Pruebas de integración para la gestión de recursos (`core::resource`) y detección de conflictos.

use simulador_gestor_procesos::core::process::ExitReason;
use simulador_gestor_procesos::core::resource::{BankerProcess, ResourcePool};
use simulador_gestor_procesos::core::scheduler::Algorithm;
use simulador_gestor_procesos::Simulator;

#[test]
fn resource_pool_solicitud_y_liberacion_basica() {
    let mut pool = ResourcePool::new();
    assert_eq!(pool.cpu_cores_free, 1);
    assert_eq!(pool.memory_free_mb, 4096);

    assert!(pool.request(1, 512).is_ok());
    assert_eq!(pool.cpu_cores_free, 0);
    assert_eq!(pool.memory_free_mb, 3584);

    pool.release(1, 512);
    assert_eq!(pool.cpu_cores_free, 1);
    assert_eq!(pool.memory_free_mb, 4096);

    // Liberar en exceso no excede la capacidad total.
    pool.release(5, 10_000);
    assert_eq!(pool.cpu_cores_free, 1);
    assert_eq!(pool.memory_free_mb, 4096);
}

#[test]
fn resource_pool_detecta_conflictos_sin_consumo_parcial() {
    let mut pool = ResourcePool::new();
    assert!(pool.request(1, 1024).is_ok());

    // Conflicto de CPU: no debe descontar memoria.
    let cpu_err = pool.request(1, 512).unwrap_err();
    assert!(cpu_err.contains("CPU"));
    assert_eq!(pool.cpu_cores_free, 0);
    assert_eq!(pool.memory_free_mb, 3072);

    // Conflicto de memoria: no debe descontar CPU ni memoria.
    pool.release_cpu(1);
    let mem_err = pool.request(1, 4000).unwrap_err();
    assert!(mem_err.contains("memoria"));
    assert_eq!(pool.cpu_cores_free, 1);
    assert_eq!(pool.memory_free_mb, 3072);
}

#[test]
fn simulator_rechaza_proceso_si_falta_memoria_y_libera_al_terminar() {
    let mut sim = Simulator::new(Algorithm::Fcfs);
    let p1 = sim.create_process("grande", 1, 10, 3000).unwrap();
    assert_eq!(sim.resource_snapshot().memory_free_mb, 1096);

    // Solicitar más memoria de la libre genera conflicto y no admite el proceso.
    let err = sim.create_process("excesivo", 1, 10, 2000).unwrap_err();
    assert!(err.contains("memoria"));
    assert_eq!(sim.active_processes().len(), 1);

    // Solicitud adicional con conflicto y luego solicitud válida.
    assert!(sim.request_extra_resources(p1, 0, 2000).is_err());
    assert!(sim.request_extra_resources(p1, 0, 500).is_ok());
    assert_eq!(sim.resource_snapshot().memory_free_mb, 596);

    // Al liberar parte de la memoria y luego terminar, todo vuelve a 4096 MB.
    assert!(sim.release_extra_resources(p1, 0, 500).is_ok());
    assert_eq!(sim.resource_snapshot().memory_free_mb, 1096);

    sim.terminate(p1, ExitReason::Error("Fallo simulado".to_string()))
        .unwrap();
    assert_eq!(sim.resource_snapshot().memory_free_mb, 4096);
    assert_eq!(sim.resource_snapshot().cpu_cores_free, 1);
}

#[test]
fn banquero_detecta_estado_seguro_y_bloquea_solicitud_insegura() {
    let mut pool = ResourcePool::new();
    pool.request(0, 2000).unwrap(); // 2096 MB libres

    let procs = vec![
        BankerProcess {
            pid: 1,
            allocated_cpu: 0,
            allocated_mem_mb: 1000,
            max_cpu: 1,
            max_mem_mb: 3500, // necesidad: 2500
        },
        BankerProcess {
            pid: 2,
            allocated_cpu: 0,
            allocated_mem_mb: 1000,
            max_cpu: 1,
            max_mem_mb: 2500, // necesidad: 1500
        },
    ];

    // Estado inicial seguro: primero termina PID=2, luego PID=1.
    assert_eq!(pool.check_safe_state(&procs).unwrap(), vec![2, 1]);

    // PID=1 solicita +700 MB -> quedarían 1396 MB libres (ninguno puede completar su máximo -> INSEGURO).
    let denied = pool.evaluate_banker_request(&procs, 1, 0, 700).unwrap_err();
    assert!(denied.contains("Banquero"));
    assert!(denied.contains("interbloqueo"));

    // PID=2 solicita +700 MB -> quedarían 1396 MB libres y PID=2 solo necesita 800 MB -> SEGURO.
    assert_eq!(
        pool.evaluate_banker_request(&procs, 2, 0, 700).unwrap(),
        vec![2, 1]
    );
}

#[test]
fn simulator_previene_interbloqueo_con_request_resources_safe() {
    let mut sim = Simulator::new(Algorithm::Fcfs);
    let p1 = sim.create_process("p1", 1, 10, 1000).unwrap();
    let p2 = sim.create_process("p2", 1, 10, 1000).unwrap();

    sim.set_process_max_demand(p1, 1, 3500).unwrap();
    sim.set_process_max_demand(p2, 1, 2500).unwrap();

    assert_eq!(sim.check_deadlock_safety().unwrap(), vec![p2, p1]);

    // Solicitud insegura de p1 es denegada y no modifica la memoria libre (2096 MB).
    assert!(sim.request_resources_safe(p1, 0, 700).is_err());
    assert_eq!(sim.resource_snapshot().memory_free_mb, 2096);

    // Solicitud segura de p2 es aprobada y actualiza memoria libre (1396 MB).
    let seq = sim.request_resources_safe(p2, 0, 700).unwrap();
    assert_eq!(seq, vec![p2, p1]);
    assert_eq!(sim.resource_snapshot().memory_free_mb, 1396);
}

#[test]
fn procesos_sin_ram_quedan_en_waiting_y_pasan_a_ready_al_liberarse_memoria() {
    use simulador_gestor_procesos::core::process::ProcessState;

    let mut sim = Simulator::new(Algorithm::Fcfs);
    let (p1, s1) = sim.admit_or_wait_process("p1", 1, 10, 3000).unwrap();
    assert_eq!(s1, ProcessState::Ready);

    // P2 (2000 MB) no cabe ahora (solo hay 1096 MB libres), pero sí cabe en 4096 MB -> Waiting.
    let (p2, s2) = sim.admit_or_wait_process("p2", 1, 10, 2000).unwrap();
    assert_eq!(s2, ProcessState::Waiting);
    assert_eq!(sim.find_process(p2).unwrap().allocated_mem_mb, 0);

    // P3 (5000 MB) supera la RAM total del sistema -> rechazado con conflicto.
    assert!(sim.admit_or_wait_process("p3", 1, 10, 5000).is_err());

    // Al terminar P1 y liberar sus 3000 MB, P2 recibe automáticamente sus 2000 MB y pasa a Ready.
    sim.terminate(p1, ExitReason::UserKill).unwrap();
    assert_eq!(sim.find_process(p2).unwrap().state, ProcessState::Ready);
    assert_eq!(sim.find_process(p2).unwrap().allocated_mem_mb, 2000);
    assert_eq!(sim.resource_snapshot().memory_free_mb, 4096 - 2000);
}
