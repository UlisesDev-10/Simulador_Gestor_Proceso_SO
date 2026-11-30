//! Pruebas de integración para comunicación (`ipc::channel`) y sincronización (`ipc::semaphore`).

use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use simulador_gestor_procesos::ipc::channel::{IpcChannel, Message};
use simulador_gestor_procesos::ipc::semaphore::{run_producer_consumer_demo, Semaphore};

#[test]
fn ipc_canal_multiples_productores_un_consumidor() {
    let channel = IpcChannel::new();
    let mut handles = Vec::new();

    for producer_pid in 1..=4 {
        let sender = channel.sender();
        handles.push(thread::spawn(move || {
            for seq in 0..5 {
                sender
                    .send(Message::new(
                        producer_pid,
                        Some(99),
                        format!("msg-{producer_pid}-{seq}"),
                    ))
                    .unwrap();
            }
        }));
    }

    for handle in handles {
        handle.join().unwrap();
    }

    let received = channel.drain();
    assert_eq!(received.len(), 20);
    assert!(received.iter().all(|m| m.to_pid == Some(99)));
}

#[test]
fn semaforo_bloquea_en_cero_y_despierta_con_signal() {
    let sem = Semaphore::new(0);
    assert!(!sem.try_wait());

    let sem_worker = sem.clone();
    let completed = Arc::new(Mutex::new(false));
    let completed_worker = Arc::clone(&completed);

    let handle = thread::spawn(move || {
        sem_worker.wait();
        *completed_worker.lock().unwrap() = true;
    });

    thread::sleep(Duration::from_millis(20));
    assert!(!*completed.lock().unwrap());

    sem.signal();
    handle.join().unwrap();
    assert!(*completed.lock().unwrap());
    assert_eq!(sem.available(), 0);
}

#[test]
fn productor_consumidor_sin_condicion_de_carrera_y_respeta_capacidad() {
    let report = run_producer_consumer_demo(3, 2, 1, 20, false);
    assert_eq!(report.produced_count, 20);
    assert_eq!(report.consumed_count, 20);
    assert!(report.max_buffer_occupancy <= 3);
    assert!(report.trace.len() >= 40);
}
