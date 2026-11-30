//! Caso de uso demostrativo: problema clásico del Productor-Consumidor
//! sincronizado con semáforos contadores (`ipc::semaphore`), `Mutex` y canales `mpsc`.

use simulador_gestor_procesos::ipc::semaphore::run_producer_consumer_demo;

fn main() {
    let report = run_producer_consumer_demo(3, 2, 1, 20, true);
    assert_eq!(report.produced_count, report.consumed_count);
    assert!(report.max_buffer_occupancy <= report.capacity);
}
