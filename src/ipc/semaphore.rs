//! Semáforo contador sobre `Arc<(Mutex<u32>, Condvar)>` y demostración Productor-Consumidor.

use std::collections::VecDeque;
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::Duration;

use crate::core::process::Pcb;
use crate::ipc::channel::{IpcChannel, Message};

/// Semáforo contador seguro para sincronización entre hilos.
#[derive(Clone)]
pub struct Semaphore {
    inner: Arc<(Mutex<u32>, Condvar)>,
}

impl Semaphore {
    /// Crea un semáforo contador con el valor inicial especificado.
    pub fn new(initial: u32) -> Self {
        Self {
            inner: Arc::new((Mutex::new(initial), Condvar::new())),
        }
    }

    /// Decrementa (`wait` / `P`). Bloquea si el valor actual es `0`.
    pub fn wait(&self) {
        let (lock, cvar) = &*self.inner;
        let mut count = cvar
            .wait_while(lock.lock().unwrap(), |c| *c == 0)
            .unwrap();
        *count -= 1;
    }

    /// Intenta decrementar sin bloquear. Devuelve `true` si adquirió un permiso.
    pub fn try_wait(&self) -> bool {
        let (lock, _) = &*self.inner;
        let mut count = lock.lock().unwrap();
        if *count > 0 {
            *count -= 1;
            true
        } else {
            false
        }
    }

    /// Incrementa (`signal` / `V`) y despierta a un hilo en espera.
    pub fn signal(&self) {
        let (lock, cvar) = &*self.inner;
        *lock.lock().unwrap() += 1;
        cvar.notify_one();
    }

    /// Consulta el valor actual del contador del semáforo.
    pub fn available(&self) -> u32 {
        let (lock, _) = &*self.inner;
        *lock.lock().unwrap()
    }
}

/// Resultado de ejecutar el caso de uso demostrativo productor-consumidor.
#[derive(Debug, Clone)]
pub struct ProducerConsumerReport {
    pub capacity: usize,
    pub producers: usize,
    pub consumers: usize,
    pub produced_count: usize,
    pub consumed_count: usize,
    pub max_buffer_occupancy: usize,
    pub trace: Vec<String>,
}

/// Ejecuta el problema clásico del productor-consumidor sincronizado con:
/// - Dos semáforos contadores (`empty` y `full`).
/// - Un `Mutex<VecDeque<String>>` para exclusión mutua sobre el buffer acotado.
/// - Un canal `IpcChannel` (`mpsc`) para recopilar la traza de eventos sin condiciones de carrera.
pub fn run_producer_consumer_demo(
    capacity: usize,
    num_producers: usize,
    num_consumers: usize,
    total_items: usize,
    verbose: bool,
) -> ProducerConsumerReport {
    let capacity = capacity.max(1);
    let num_producers = num_producers.max(1);
    let num_consumers = num_consumers.max(1);

    let buffer = Arc::new(Mutex::new(VecDeque::<String>::with_capacity(capacity)));
    let max_occupancy = Arc::new(Mutex::new(0usize));
    let empty_slots = Semaphore::new(capacity as u32);
    let full_slots = Semaphore::new(0);
    let next_item_id = Arc::new(Mutex::new(0usize));
    let remaining_to_consume = Arc::new(Mutex::new(total_items));

    let log_channel = IpcChannel::new();

    if verbose {
        println!("[IPC] Buffer capacidad: {capacity}");
        println!("[IPC] Productores: {num_producers}  Consumidores: {num_consumers}");
    }

    let mut producer_handles = Vec::with_capacity(num_producers);
    for idx in 0..num_producers {
        let pcb = Pcb::new(&format!("Productor-{}", idx + 1), 1, 10, 64);
        let pid = pcb.pid;
        let name = pcb.name;
        let buffer = Arc::clone(&buffer);
        let max_occupancy = Arc::clone(&max_occupancy);
        let empty = empty_slots.clone();
        let full = full_slots.clone();
        let next_item = Arc::clone(&next_item_id);
        let tx = log_channel.sender();

        producer_handles.push(thread::spawn(move || {
            loop {
                let item_num = {
                    let mut guard = next_item.lock().unwrap();
                    if *guard >= total_items {
                        break;
                    }
                    let id = *guard;
                    *guard += 1;
                    id
                };

                let item = format!("item_{item_num}");

                // Si no hay espacio disponible inmediatamente, registra la espera antes de bloquearse.
                if !empty.try_wait() {
                    let msg = format!("[PID={pid} | {name:<11}] ESPERA — buffer lleno");
                    if verbose {
                        println!("{msg}");
                    }
                    let _ = tx.send(Message::new(pid, None, msg));
                    empty.wait();
                }

                let occupancy = {
                    let mut buf = buffer.lock().unwrap();
                    buf.push_back(item.clone());
                    let len = buf.len();
                    let mut max_guard = max_occupancy.lock().unwrap();
                    if len > *max_guard {
                        *max_guard = len;
                    }
                    len
                };

                let msg = format!(
                    "[PID={pid} | {name:<11}] produce -> {item} (buffer: {occupancy}/{capacity})"
                );
                if verbose {
                    println!("{msg}");
                }
                let _ = tx.send(Message::new(pid, None, msg));

                full.signal();
                thread::sleep(Duration::from_millis(2));
            }
        }));
    }

    let mut consumer_handles = Vec::with_capacity(num_consumers);
    for idx in 0..num_consumers {
        let label = if num_consumers == 1 {
            "Consumidor".to_string()
        } else {
            format!("Consumidor-{}", idx + 1)
        };
        let pcb = Pcb::new(&label, 1, 10, 64);
        let pid = pcb.pid;
        let name = pcb.name;
        let buffer = Arc::clone(&buffer);
        let empty = empty_slots.clone();
        let full = full_slots.clone();
        let remaining = Arc::clone(&remaining_to_consume);
        let tx = log_channel.sender();

        consumer_handles.push(thread::spawn(move || {
            let mut consumed_local = 0usize;
            loop {
                {
                    let mut rem = remaining.lock().unwrap();
                    if *rem == 0 {
                        break;
                    }
                    *rem -= 1;
                }

                if !full.try_wait() {
                    let msg = format!("[PID={pid} | {name:<11}] ESPERA — buffer vacío");
                    if verbose {
                        println!("{msg}");
                    }
                    let _ = tx.send(Message::new(pid, None, msg));
                    full.wait();
                }

                let (item, occupancy) = {
                    let mut buf = buffer.lock().unwrap();
                    let item = buf
                        .pop_front()
                        .expect("el semáforo full garantiza al menos un elemento");
                    (item, buf.len())
                };

                consumed_local += 1;
                let msg = format!(
                    "[PID={pid} | {name:<11}] consume <- {item} (buffer: {occupancy}/{capacity})"
                );
                if verbose {
                    println!("{msg}");
                }
                let _ = tx.send(Message::new(pid, None, msg));

                empty.signal();
                thread::sleep(Duration::from_millis(4));
            }
            consumed_local
        }));
    }

    for handle in producer_handles {
        handle.join().unwrap();
    }

    let mut consumed_count = 0usize;
    for handle in consumer_handles {
        consumed_count += handle.join().unwrap();
    }

    let trace: Vec<String> = log_channel.drain().into_iter().map(|m| m.payload).collect();
    let max_buffer_occupancy = *max_occupancy.lock().unwrap();

    if verbose {
        println!(
            "[IPC] {total_items} ítems producidos / {consumed_count} consumidos — Sin condición de carrera"
        );
    }

    ProducerConsumerReport {
        capacity,
        producers: num_producers,
        consumers: num_consumers,
        produced_count: total_items,
        consumed_count,
        max_buffer_occupancy,
        trace,
    }
}
