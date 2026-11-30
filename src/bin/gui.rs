//! Interfaz gráfica de escritorio nativa en Rust con `eframe` (`egui`).
//!
//! Se conecta directamente al núcleo real del proyecto (`Simulator`, `core`, `ipc`, `ui::logger`)
//! sin modificar ni reemplazar la CLI de `src/main.rs`.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use eframe::egui::{self, Color32, CornerRadius, RichText, Stroke, Vec2};

use simulador_gestor_procesos::core::process::{ExitReason, Pcb, ProcessState};
use simulador_gestor_procesos::core::scheduler::Algorithm;
use simulador_gestor_procesos::core::{Simulator, StepOutcome};
use simulador_gestor_procesos::ipc::channel::{IpcChannel, Message};
use simulador_gestor_procesos::ipc::semaphore::Semaphore;
use simulador_gestor_procesos::ui::logger::format_timestamp;

const BUFFER_CAPACITY: usize = 3;

const PROCESS_NAMES: &[&str] = &[
    "editor",
    "compilador",
    "servidor_web",
    "base_datos",
    "navegador",
    "audio_srv",
    "indexador",
    "backup",
    "net_daemon",
    "render",
    "shell",
    "monitor",
];

/// Generador pseudoaleatorio ligero (xorshift64) sin dependencias externas.
struct SimpleRng {
    state: u64,
}

impl SimpleRng {
    fn from_clock() -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos() as u64)
            .unwrap_or(0x9E37_79B9_7F4A_7C15);
        let seed = if nanos == 0 {
            0xA5A5_5A5A_1234_5678
        } else {
            nanos ^ 0x9E37_79B9_7F4A_7C15
        };
        Self { state: seed }
    }

    fn next_u64(&mut self) -> u64 {
        let mut x = self.state;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.state = x;
        x
    }

    fn range_u64(&mut self, min: u64, max_inclusive: u64) -> u64 {
        let span = max_inclusive.saturating_sub(min).saturating_add(1);
        min + (self.next_u64() % span)
    }

    fn range_u8(&mut self, min: u8, max_inclusive: u8) -> u8 {
        self.range_u64(min as u64, max_inclusive as u64) as u8
    }

    fn chance(&mut self, percent: u8) -> bool {
        (self.next_u64() % 100) < (percent as u64)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AlgoChoice {
    Fcfs,
    Sjf,
    RoundRobin,
    Priority,
}

impl AlgoChoice {
    fn from_algorithm(algo: &Algorithm) -> Self {
        match algo {
            Algorithm::Fcfs => Self::Fcfs,
            Algorithm::Sjf => Self::Sjf,
            Algorithm::RoundRobin { .. } => Self::RoundRobin,
            Algorithm::Priority => Self::Priority,
        }
    }

    fn label(self) -> &'static str {
        match self {
            Self::Fcfs => "FCFS",
            Self::Sjf => "SJF",
            Self::RoundRobin => "Round Robin",
            Self::Priority => "Prioridad",
        }
    }
}

/// Estado compartido en vivo para la ventana de demostración Productor-Consumidor.
struct LiveIpcState {
    running: bool,
    finished: bool,
    logged_completion: bool,
    capacity: usize,
    produced: usize,
    consumed: usize,
    max_occupancy: usize,
    empty_sem: u32,
    full_sem: u32,
    buffer: Vec<String>,
    producer_1_status: String,
    producer_2_status: String,
    consumer_status: String,
}

impl Default for LiveIpcState {
    fn default() -> Self {
        Self {
            running: false,
            finished: false,
            logged_completion: false,
            capacity: BUFFER_CAPACITY,
            produced: 0,
            consumed: 0,
            max_occupancy: 0,
            empty_sem: BUFFER_CAPACITY as u32,
            full_sem: 0,
            buffer: Vec::new(),
            producer_1_status: "En espera".to_string(),
            producer_2_status: "En espera".to_string(),
            consumer_status: "En espera".to_string(),
        }
    }
}

struct ProcessManagerApp {
    sim: Simulator,
    algo_choice: AlgoChoice,
    quantum: u64,
    sim_clock_ms: u64,

    // Ejecución automática y simulación de E/S (Running <-> Waiting)
    auto_run: bool,
    auto_tick_counter: u64,
    last_tick: Instant,
    tick_interval_ms: u64,
    rng: SimpleRng,
    waiting_io_ticks: HashMap<u32, u8>,
    just_resumed_pids: HashSet<u32>,

    // Estado automático de Banquero e IPC durante Ejecutar Auto
    banker_status: Option<(bool, String)>,
    last_ipc_message: Option<String>,
    ipc_state: Arc<Mutex<LiveIpcState>>,
    ipc_keep_running: Arc<AtomicBool>,

    // Alerta superior (errores / conflictos / confirmaciones)
    status_banner: Option<(bool, String)>,

    // Modal de creación de procesos (aleatorio por lote N + manual)
    show_create_modal: bool,
    batch_count: usize,
    generated_seq: u32,
    new_name: String,
    new_priority: u8,
    new_burst: u64,
    new_mem_mb: u32,
    create_error: Option<String>,
}

impl ProcessManagerApp {
    fn new() -> Self {
        let initial_algo = Algorithm::RoundRobin { quantum: 4 };
        Self {
            sim: Simulator::new(initial_algo),
            algo_choice: AlgoChoice::RoundRobin,
            quantum: 4,
            sim_clock_ms: 0,
            auto_run: false,
            auto_tick_counter: 0,
            last_tick: Instant::now(),
            tick_interval_ms: 650,
            rng: SimpleRng::from_clock(),
            waiting_io_ticks: HashMap::new(),
            just_resumed_pids: HashSet::new(),
            banker_status: None,
            last_ipc_message: None,
            ipc_state: Arc::new(Mutex::new(LiveIpcState::default())),
            ipc_keep_running: Arc::new(AtomicBool::new(false)),
            status_banner: None,
            show_create_modal: false,
            batch_count: 5,
            generated_seq: 0,
            new_name: String::new(),
            new_priority: 2,
            new_burst: 12,
            new_mem_mb: 256,
            create_error: None,
        }
    }

    fn run_banker_check_auto(&mut self) {
        if self.sim.active_processes().is_empty() {
            self.banker_status = None;
            return;
        }
        match self.sim.check_deadlock_safety() {
            Ok(seq) => {
                let preview: Vec<String> = seq.iter().take(6).map(|p| format!("P{p}")).collect();
                let suffix = if seq.len() > 6 { ", ..." } else { "" };
                self.banker_status = Some((
                    true,
                    format!("SEGURO ([{}{suffix}])", preview.join(", ")),
                ));
            }
            Err(err) => {
                self.banker_status = Some((false, err));
            }
        }
    }

    fn send_auto_ipc_message(&mut self) {
        let active: Vec<(u32, String)> = self
            .sim
            .active_processes()
            .into_iter()
            .map(|p| (p.pid, p.name.clone()))
            .collect();
        if active.len() < 2 {
            return;
        }
        let (from_pid, from_name) = &active[0];
        let target_idx = 1 + ((self.rng.next_u64() as usize) % (active.len() - 1));
        let (to_pid, to_name) = &active[target_idx];

        let payloads = [
            "SYNC_OK: datos compartidos listos",
            "IPC_ACK: ciclo de CPU sincronizado",
            "MEM_NOTIFY: bloque liberado",
            "EVENT_SIG: señal de sincronización",
        ];
        let text = payloads[(self.rng.next_u64() as usize) % payloads.len()];

        let chan = IpcChannel::new();
        let tx = chan.sender();
        if tx
            .send(Message::new(*from_pid, Some(*to_pid), text))
            .is_ok()
            && let Ok(received) = chan.recv()
        {
            let formatted = format!(
                "PID={} ({from_name}) -> PID={} ({to_name}): \"{}\"",
                received.from_pid,
                received.to_pid.unwrap_or(0),
                received.payload
            );
            self.sim.logger.log_event(
                Some(received.from_pid),
                Some(from_name),
                format!("IPC mpsc -> PID={to_pid}: \"{}\"", received.payload),
            );
            self.last_ipc_message = Some(formatted);
        }
    }

    fn apply_selected_algorithm(&mut self) {
        let new_algo = match self.algo_choice {
            AlgoChoice::Fcfs => Algorithm::Fcfs,
            AlgoChoice::Sjf => Algorithm::Sjf,
            AlgoChoice::RoundRobin => Algorithm::RoundRobin {
                quantum: self.quantum.max(1),
            },
            AlgoChoice::Priority => Algorithm::Priority,
        };
        if self.sim.scheduler.algorithm != new_algo {
            self.sim.change_algorithm(new_algo);
            self.status_banner = Some((
                true,
                format!("Algoritmo cambiado a {}", self.sim.scheduler.algorithm),
            ));
        }
    }

    fn advance_waiting_io(&mut self) {
        let active_waiting: HashSet<u32> = self.sim.waiting.iter().map(|p| p.pid).collect();
        self.waiting_io_ticks
            .retain(|pid, _| active_waiting.contains(pid));

        let mut to_resume = Vec::new();
        for (pid, remaining_ticks) in self.waiting_io_ticks.iter_mut() {
            if *remaining_ticks <= 1 {
                to_resume.push(*pid);
            } else {
                *remaining_ticks -= 1;
            }
        }

        for pid in to_resume {
            self.waiting_io_ticks.remove(&pid);
            let proc_name = self
                .sim
                .waiting
                .iter()
                .find(|p| p.pid == pid)
                .map(|p| p.name.clone())
                .unwrap_or_else(|| format!("PID={pid}"));
            if self.sim.resume_process(pid).is_ok() {
                self.just_resumed_pids.insert(pid);
                self.sim.logger.log_event(
                    Some(pid),
                    Some(&proc_name),
                    "E/S completada -> reanudado automáticamente (Waiting -> Ready)",
                );
            }
        }
    }

    fn execute_one_step(&mut self, is_auto: bool) {
        if is_auto {
            self.auto_tick_counter += 1;
            self.advance_waiting_io();
            if self.auto_tick_counter.is_multiple_of(3) {
                self.run_banker_check_auto();
            }
            if self.auto_tick_counter.is_multiple_of(2) {
                self.send_auto_ipc_message();
            }
        }

        // Paso 1: si la CPU está libre, despacha el siguiente proceso y lo deja visible en Running.
        if self.sim.running.is_none() {
            match self.sim.dispatch_next() {
                Ok(Some(pid)) => {
                    let name = self
                        .sim
                        .running
                        .as_ref()
                        .map(|p| p.name.clone())
                        .unwrap_or_default();
                    self.status_banner = Some((
                        true,
                        format!(
                            "PID={pid} ({name}) pasó de Ready -> Running (CPU 1/1 ocupada)."
                        ),
                    ));
                }
                Ok(None) => {
                    if is_auto && !self.waiting_io_ticks.is_empty() {
                        self.status_banner = Some((
                            true,
                            format!(
                                "CPU libre: esperando finalización de E/S de {} proceso(s) en Waiting...",
                                self.waiting_io_ticks.len()
                            ),
                        ));
                    } else {
                        self.stop_auto_simulation();
                        self.status_banner = Some((
                            true,
                            "CPU libre: no hay procesos pendientes en la cola de listos."
                                .to_string(),
                        ));
                    }
                }
                Err(err) => {
                    self.stop_auto_simulation();
                    self.status_banner = Some((false, err));
                }
            }
            return;
        }

        // Durante Ejecutar Auto, emula bloqueos realistas de E/S / sincronización (Running -> Waiting).
        if is_auto
            && let Some(running) = self.sim.running.as_ref()
        {
            let pid = running.pid;
            let name = running.name.clone();
            let can_block = running.remaining_burst > 2 && !self.just_resumed_pids.remove(&pid);

            if can_block && self.rng.chance(35) {
                if let Err(err) = self.sim.suspend_process(pid) {
                    self.status_banner = Some((false, err));
                } else {
                    let wait_ticks = self.rng.range_u8(2, 4);
                    self.waiting_io_ticks.insert(pid, wait_ticks);
                    self.sim.logger.log_event(
                        Some(pid),
                        Some(&name),
                        format!(
                            "Bloqueo E/S simulado -> Waiting ({wait_ticks} ticks, CPU liberada)"
                        ),
                    );
                    self.status_banner = Some((
                        true,
                        format!(
                            "PID={pid} ({name}) bloqueado por E/S -> Waiting ({wait_ticks} ticks); CPU liberada."
                        ),
                    ));
                }
                return;
            }
        }

        // Paso 2: si hay un proceso en Running, ejecuta su quantum (RR) o ráfaga (FCFS/SJF/Prioridad).
        match self.sim.step() {
            Ok(StepOutcome::Idle) => {
                if !is_auto || self.waiting_io_ticks.is_empty() {
                    self.stop_auto_simulation();
                }
                self.status_banner =
                    Some((true, "CPU libre: no hay procesos pendientes.".to_string()));
            }
            Ok(StepOutcome::Preempted {
                pid,
                name,
                used_ms,
                remaining_ms,
            }) => {
                self.sim_clock_ms += used_ms;
                self.status_banner = Some((
                    true,
                    format!(
                        "PID={pid} ({name}) ejecutó {used_ms} ms -> Quantum expirado, volvió a Ready (restante: {remaining_ms} ms)."
                    ),
                ));
            }
            Ok(StepOutcome::Completed {
                pid,
                name,
                used_ms,
                total_cpu_used_ms,
            }) => {
                self.sim_clock_ms += used_ms;
                self.waiting_io_ticks.remove(&pid);
                self.just_resumed_pids.remove(&pid);
                self.status_banner = Some((
                    true,
                    format!(
                        "PID={pid} ({name}) finalizó Normal ({total_cpu_used_ms} ms) y liberó sus recursos."
                    ),
                ));
            }
            Err(err) => {
                self.auto_run = false;
                self.status_banner = Some((false, err));
            }
        }
    }

    fn generate_random_processes(&mut self, count: usize) {
        let count = count.clamp(1, 50);
        let mut ready_count = 0usize;
        let mut waiting_mem_count = 0usize;
        let mut rejected = 0usize;
        let mut last_error: Option<String> = None;

        for _ in 0..count {
            self.generated_seq += 1;
            let base_idx = (self.rng.next_u64() as usize) % PROCESS_NAMES.len();
            let name = format!("{}_{}", PROCESS_NAMES[base_idx], self.generated_seq);
            let priority = self.rng.range_u8(0, 9);
            let cpu_burst = self.rng.range_u64(8, 32);
            // Bloques de 64 MB en el rango [128, 1024] MB
            let mem_mb = 128 + (self.rng.range_u64(0, 14) as u32) * 64;

            match self
                .sim
                .admit_or_wait_process(&name, priority, cpu_burst, mem_mb)
            {
                Ok((_, ProcessState::Ready)) => ready_count += 1,
                Ok((_, ProcessState::Waiting)) => waiting_mem_count += 1,
                Ok(_) => ready_count += 1,
                Err(err) => {
                    rejected += 1;
                    last_error = Some(err);
                }
            }
        }

        if rejected == 0 && waiting_mem_count == 0 {
            let summary = format!(
                "Generador aleatorio: {ready_count}/{count} procesos creados en Ready (dentro de 4096 MB)."
            );
            self.sim.logger.log_event(None, None, summary.clone());
            self.status_banner = Some((true, summary));
            self.create_error = None;
        } else if rejected == 0 {
            let summary = format!(
                "Generador aleatorio: {ready_count} en Ready y {waiting_mem_count} en Waiting (esperando liberación de RAM)."
            );
            self.sim.logger.log_event(None, None, summary.clone());
            self.status_banner = Some((true, summary));
            self.create_error = None;
        } else {
            let summary = format!(
                "Generador aleatorio: {ready_count} en Ready, {waiting_mem_count} esperando RAM, {rejected} rechazados."
            );
            self.sim.logger.log_event(None, None, summary.clone());
            let detail = last_error.unwrap_or_else(|| "Memoria insuficiente".to_string());
            self.create_error = Some(format!("{summary} ({detail})"));
            self.status_banner = Some((false, summary));
        }
    }

    fn stop_auto_simulation(&mut self) {
        self.auto_run = false;
        self.ipc_keep_running.store(false, Ordering::SeqCst);
    }

    fn start_live_producer_consumer(&mut self, ctx: egui::Context) {
        {
            let mut st = self.ipc_state.lock().unwrap();
            if st.running {
                self.ipc_keep_running.store(true, Ordering::SeqCst);
                return;
            }
            *st = LiveIpcState {
                running: true,
                finished: false,
                logged_completion: false,
                capacity: BUFFER_CAPACITY,
                empty_sem: BUFFER_CAPACITY as u32,
                full_sem: 0,
                producer_1_status: "Produciendo...".to_string(),
                producer_2_status: "Produciendo...".to_string(),
                consumer_status: "Consumiendo...".to_string(),
                ..LiveIpcState::default()
            };
        }

        let keep_running = Arc::new(AtomicBool::new(true));
        self.ipc_keep_running = Arc::clone(&keep_running);

        self.sim.logger.log_event(
            None,
            None,
            format!(
                "IPC Productor-Consumidor iniciado en continuo (cap={BUFFER_CAPACITY}, 2 prod, 1 cons)"
            ),
        );

        let shared_ui = Arc::clone(&self.ipc_state);
        thread::spawn(move || {
            let buffer = Arc::new(Mutex::new(VecDeque::<String>::with_capacity(BUFFER_CAPACITY)));
            let empty = Semaphore::new(BUFFER_CAPACITY as u32);
            let full = Semaphore::new(0);
            let next_id = Arc::new(Mutex::new(0usize));
            let producers_done = Arc::new(AtomicBool::new(false));
            let channel = IpcChannel::new();

            let mut prod_handles = Vec::new();
            for p_idx in 0..2 {
                let pcb = Pcb::new(&format!("Productor-{}", p_idx + 1), 1, 10, 64);
                let pid = pcb.pid;
                let name = pcb.name;
                let buf = Arc::clone(&buffer);
                let empty_c = empty.clone();
                let full_c = full.clone();
                let next_c = Arc::clone(&next_id);
                let keep_c = Arc::clone(&keep_running);
                let ui_c = Arc::clone(&shared_ui);
                let tx = channel.sender();
                let ctx_c = ctx.clone();

                prod_handles.push(thread::spawn(move || {
                    while keep_c.load(Ordering::SeqCst) {
                        if !empty_c.try_wait() {
                            let msg = format!("[PID={pid} | {name}] ESPERA — buffer lleno");
                            {
                                let mut ui = ui_c.lock().unwrap();
                                if p_idx == 0 {
                                    ui.producer_1_status = "ESPERA (buffer lleno)".to_string();
                                } else {
                                    ui.producer_2_status = "ESPERA (buffer lleno)".to_string();
                                }
                            }
                            let _ = tx.send(Message::new(pid, None, msg));
                            ctx_c.request_repaint();
                            empty_c.wait();
                        }

                        if !keep_c.load(Ordering::SeqCst) {
                            empty_c.signal();
                            break;
                        }

                        let item_num = {
                            let mut guard = next_c.lock().unwrap();
                            let id = *guard;
                            *guard += 1;
                            id
                        };
                        let item = format!("item_{item_num}");

                        let snapshot: Vec<String> = {
                            let mut b = buf.lock().unwrap();
                            b.push_back(item.clone());
                            b.iter().cloned().collect()
                        };
                        full_c.signal();

                        let occ = snapshot.len();
                        let msg = format!(
                            "[PID={pid} | {name}] produce -> {item} (buffer: {occ}/{BUFFER_CAPACITY})"
                        );
                        {
                            let mut ui = ui_c.lock().unwrap();
                            ui.produced += 1;
                            ui.max_occupancy = ui.max_occupancy.max(occ);
                            ui.buffer = snapshot;
                            ui.empty_sem = empty_c.available();
                            ui.full_sem = full_c.available();
                            if p_idx == 0 {
                                ui.producer_1_status = format!("Produjo {item}");
                            } else {
                                ui.producer_2_status = format!("Produjo {item}");
                            }
                        }
                        let _ = tx.send(Message::new(pid, None, msg));
                        ctx_c.request_repaint();
                        thread::sleep(Duration::from_millis(440));
                    }

                    let mut ui = ui_c.lock().unwrap();
                    if p_idx == 0 {
                        ui.producer_1_status = "Finalizado".to_string();
                    } else {
                        ui.producer_2_status = "Finalizado".to_string();
                    }
                    ctx_c.request_repaint();
                }));
            }

            let cons_pcb = Pcb::new("Consumidor", 1, 10, 64);
            let cons_pid = cons_pcb.pid;
            let buf_c = Arc::clone(&buffer);
            let empty_c = empty.clone();
            let full_c = full.clone();
            let keep_c = Arc::clone(&keep_running);
            let done_c = Arc::clone(&producers_done);
            let ui_c = Arc::clone(&shared_ui);
            let tx_c = channel.sender();
            let ctx_c = ctx.clone();

            let cons_handle = thread::spawn(move || {
                loop {
                    if !full_c.try_wait() {
                        if done_c.load(Ordering::SeqCst) && buf_c.lock().unwrap().is_empty() {
                            break;
                        }
                        let msg = format!("[PID={cons_pid} | Consumidor] ESPERA — buffer vacío");
                        {
                            let mut ui = ui_c.lock().unwrap();
                            ui.consumer_status = "ESPERA (buffer vacío)".to_string();
                        }
                        let _ = tx_c.send(Message::new(cons_pid, None, msg));
                        ctx_c.request_repaint();
                        full_c.wait();
                    }

                    let popped: Option<(String, Vec<String>)> = {
                        let mut b = buf_c.lock().unwrap();
                        b.pop_front()
                            .map(|item| (item, b.iter().cloned().collect()))
                    };

                    let Some((item, snapshot)) = popped else {
                        if done_c.load(Ordering::SeqCst) {
                            break;
                        }
                        continue;
                    };
                    empty_c.signal();

                    let occ = snapshot.len();
                    let msg = format!(
                        "[PID={cons_pid} | Consumidor] consume <- {item} (buffer: {occ}/{BUFFER_CAPACITY})"
                    );
                    {
                        let mut ui = ui_c.lock().unwrap();
                        ui.consumed += 1;
                        ui.buffer = snapshot;
                        ui.empty_sem = empty_c.available();
                        ui.full_sem = full_c.available();
                        ui.consumer_status = format!("Consumió {item}");
                    }
                    let _ = tx_c.send(Message::new(cons_pid, None, msg));
                    ctx_c.request_repaint();

                    let delay_ms = if keep_c.load(Ordering::SeqCst) { 680 } else { 80 };
                    thread::sleep(Duration::from_millis(delay_ms));
                }

                let mut ui = ui_c.lock().unwrap();
                ui.consumer_status = "Finalizado".to_string();
                ctx_c.request_repaint();
            });

            for h in prod_handles {
                let _ = h.join();
            }
            producers_done.store(true, Ordering::SeqCst);
            full.signal();
            let _ = cons_handle.join();
            let _ = channel.drain();

            let mut ui = shared_ui.lock().unwrap();
            ui.running = false;
            ui.finished = true;
            ui.empty_sem = empty.available();
            ui.full_sem = full.available();
            ctx.request_repaint();
        });
    }

    fn render_top_bar(&mut self, ctx: &egui::Context) {
        egui::TopBottomPanel::top("top_bar")
            .frame(
                egui::Frame::new()
                    .fill(Color32::from_rgb(15, 23, 42))
                    .inner_margin(egui::Margin::symmetric(14, 10))
                    .stroke(Stroke::new(1.0_f32, Color32::from_rgb(38, 52, 77))),
            )
            .show(ctx, |ui| {
                // Fila 1: Título + Selector de Algoritmo + Botones principales
                ui.horizontal_wrapped(|ui| {
                    ui.label(
                        RichText::new("Simulador de Gestión de Procesos")
                            .size(19.0)
                            .strong()
                            .color(Color32::from_rgb(241, 245, 249)),
                    );

                    ui.separator();

                    ui.label(RichText::new("Algoritmo:").color(Color32::from_rgb(148, 163, 184)));
                    let prev_algo = self.algo_choice;
                    egui::ComboBox::from_id_salt("algo_selector")
                        .selected_text(self.algo_choice.label())
                        .width(120.0)
                        .show_ui(ui, |ui| {
                            ui.selectable_value(&mut self.algo_choice, AlgoChoice::Fcfs, "FCFS");
                            ui.selectable_value(&mut self.algo_choice, AlgoChoice::Sjf, "SJF");
                            ui.selectable_value(
                                &mut self.algo_choice,
                                AlgoChoice::RoundRobin,
                                "Round Robin",
                            );
                            ui.selectable_value(
                                &mut self.algo_choice,
                                AlgoChoice::Priority,
                                "Prioridad",
                            );
                        });
                    if self.algo_choice != prev_algo {
                        self.apply_selected_algorithm();
                    }

                    if self.algo_choice == AlgoChoice::RoundRobin {
                        ui.label(RichText::new("Quantum:").color(Color32::from_rgb(148, 163, 184)));
                        let prev_q = self.quantum;
                        ui.add(
                            egui::DragValue::new(&mut self.quantum)
                                .range(1..=100)
                                .suffix(" ms"),
                        );
                        if self.quantum != prev_q {
                            self.apply_selected_algorithm();
                        }
                    }

                    ui.separator();

                    if ui
                        .add(
                            egui::Button::new(RichText::new("+ Crear Proceso").strong())
                                .fill(Color32::from_rgb(37, 99, 235)),
                        )
                        .clicked()
                    {
                        self.show_create_modal = true;
                        self.create_error = None;
                    }

                    let step_label = if self.sim.running.is_some() {
                        "Ejecutar Turno (Tick)"
                    } else {
                        "Despachar a CPU (Tick)"
                    };
                    if ui
                        .add(
                            egui::Button::new(step_label)
                                .fill(Color32::from_rgb(30, 58, 138)),
                        )
                        .clicked()
                    {
                        self.execute_one_step(false);
                    }

                    let (auto_label, auto_color) = if self.auto_run {
                        ("Pausar Auto", Color32::from_rgb(180, 83, 9))
                    } else {
                        ("Ejecutar Auto", Color32::from_rgb(21, 128, 61))
                    };
                    if ui
                        .add(egui::Button::new(auto_label).fill(auto_color))
                        .clicked()
                    {
                        if self.auto_run {
                            self.stop_auto_simulation();
                        } else {
                            self.auto_run = true;
                            self.last_tick = Instant::now();
                            self.run_banker_check_auto();
                            self.send_auto_ipc_message();
                            self.start_live_producer_consumer(ctx.clone());
                        }
                    }

                    if ui.button("Reiniciar").clicked() {
                        let current_algo = self.sim.scheduler.algorithm.clone();
                        self.sim = Simulator::new(current_algo);
                        self.algo_choice = AlgoChoice::from_algorithm(&self.sim.scheduler.algorithm);
                        self.sim_clock_ms = 0;
                        self.stop_auto_simulation();
                        self.auto_tick_counter = 0;
                        self.waiting_io_ticks.clear();
                        self.just_resumed_pids.clear();
                        self.generated_seq = 0;
                        self.banker_status = None;
                        self.last_ipc_message = None;
                        if let Ok(mut ipc) = self.ipc_state.lock()
                            && !ipc.running
                        {
                            *ipc = LiveIpcState::default();
                        }
                        self.status_banner = Some((
                            true,
                            "Simulador reiniciado (1 CPU, 4096 MB libres).".to_string(),
                        ));
                    }
                });

                ui.add_space(8.0);

                // Fila 2: Indicadores visuales de CPU y Memoria RAM + reloj + Banquero
                let snap = self.sim.resource_snapshot();
                let cpu_ratio = if snap.total_cpu_cores() > 0 {
                    snap.cpu_cores_used() as f32 / snap.total_cpu_cores() as f32
                } else {
                    0.0
                };
                let mem_ratio = if snap.total_memory_mb() > 0 {
                    snap.memory_used_mb() as f32 / snap.total_memory_mb() as f32
                } else {
                    0.0
                };

                ui.horizontal_wrapped(|ui| {
                    ui.label(RichText::new("CPU:").strong());
                    let cpu_text = match &self.sim.running {
                        Some(p) => format!(
                            "{}/{} núcleos (PID={} {})",
                            snap.cpu_cores_used(),
                            snap.total_cpu_cores(),
                            p.pid,
                            p.name
                        ),
                        None => format!("{}/{} núcleos (Libre)", snap.cpu_cores_used(), snap.total_cpu_cores()),
                    };
                    ui.add(
                        egui::ProgressBar::new(cpu_ratio)
                            .desired_width(230.0)
                            .fill(Color32::from_rgb(16, 185, 129))
                            .text(cpu_text),
                    );

                    ui.add_space(12.0);

                    ui.label(RichText::new("Memoria RAM:").strong());
                    let mem_color = if mem_ratio > 0.85 {
                        Color32::from_rgb(239, 68, 68)
                    } else if mem_ratio > 0.6 {
                        Color32::from_rgb(245, 158, 11)
                    } else {
                        Color32::from_rgb(56, 189, 248)
                    };
                    ui.add(
                        egui::ProgressBar::new(mem_ratio)
                            .desired_width(270.0)
                            .fill(mem_color)
                            .text(format!(
                                "{} MB / {} MB usados ({} MB libres)",
                                snap.memory_used_mb(),
                                snap.total_memory_mb(),
                                snap.memory_free_mb
                            )),
                    );

                    ui.add_space(12.0);
                    ui.label(
                        RichText::new(format!("Reloj: {} ms", self.sim_clock_ms))
                            .monospace()
                            .color(Color32::from_rgb(56, 189, 248)),
                    );

                    ui.add_space(12.0);
                    let (b_text, b_color) = match &self.banker_status {
                        Some((true, detail)) => {
                            (format!("Banquero: {detail}"), Color32::from_rgb(110, 231, 183))
                        }
                        Some((false, detail)) => {
                            (format!("Banquero: {detail}"), Color32::from_rgb(252, 165, 165))
                        }
                        None => (
                            "Banquero: activo con Ejecutar Auto".to_string(),
                            Color32::from_rgb(148, 163, 184),
                        ),
                    };
                    ui.label(RichText::new(b_text).monospace().size(11.5).color(b_color));
                });

                if let Some((ok, msg)) = &self.status_banner {
                    ui.add_space(6.0);
                    let (bg, fg) = if *ok {
                        (Color32::from_rgb(6, 78, 59), Color32::from_rgb(167, 243, 208))
                    } else {
                        (Color32::from_rgb(127, 29, 29), Color32::from_rgb(254, 202, 202))
                    };
                    egui::Frame::new()
                        .fill(bg)
                        .corner_radius(CornerRadius::same(6))
                        .inner_margin(egui::Margin::symmetric(10, 5))
                        .show(ui, |ui| {
                            ui.label(RichText::new(msg).color(fg).strong());
                        });
                }
            });
    }

    fn render_left_panel(&mut self, ctx: &egui::Context) {
        egui::SidePanel::left("left_panel")
            .default_width(360.0)
            .min_width(290.0)
            .frame(
                egui::Frame::new()
                    .fill(Color32::from_rgb(13, 19, 34))
                    .inner_margin(egui::Margin::same(12))
                    .stroke(Stroke::new(1.0_f32, Color32::from_rgb(38, 52, 77))),
            )
            .show(ctx, |ui| {
                // 1. Cola de Listos
                ui.label(
                    RichText::new(format!("Cola de Listos ({})", self.sim.scheduler.algorithm))
                        .size(14.0)
                        .strong()
                        .color(Color32::from_rgb(56, 189, 248)),
                );
                ui.add_space(4.0);

                egui::Frame::new()
                    .fill(Color32::from_rgb(19, 28, 49))
                    .corner_radius(CornerRadius::same(8))
                    .inner_margin(egui::Margin::same(8))
                    .stroke(Stroke::new(1.0_f32, Color32::from_rgb(45, 62, 92)))
                    .show(ui, |ui| {
                        let ready = self.sim.scheduler.ordered_ready_queue();
                        if ready.is_empty() {
                            ui.label(
                                RichText::new("Cola vacía — crea procesos con '+ Crear Proceso'.")
                                    .italics()
                                    .color(Color32::from_rgb(148, 163, 184)),
                            );
                        } else {
                            egui::ScrollArea::vertical()
                                .id_salt("ready_scroll")
                                .max_height(155.0)
                                .show(ui, |ui| {
                                    for (pos, pcb) in ready.iter().enumerate() {
                                        ui.horizontal(|ui| {
                                            ui.label(
                                                RichText::new(format!("{}.", pos + 1))
                                                    .monospace()
                                                    .color(Color32::from_rgb(148, 163, 184)),
                                            );
                                            ui.label(
                                                RichText::new(format!("PID={}", pcb.pid))
                                                    .monospace()
                                                    .strong()
                                                    .color(Color32::from_rgb(125, 211, 252)),
                                            );
                                            ui.label(RichText::new(&pcb.name).strong());
                                            ui.with_layout(
                                                egui::Layout::right_to_left(egui::Align::Center),
                                                |ui| {
                                                    ui.label(
                                                        RichText::new(format!(
                                                            "P{} | {}ms",
                                                            pcb.priority, pcb.remaining_burst
                                                        ))
                                                        .monospace()
                                                        .color(Color32::from_rgb(203, 213, 225)),
                                                    );
                                                },
                                            );
                                        });
                                    }
                                });
                        }
                    });

                ui.add_space(12.0);

                // 2. Cola de Suspendidos / Esperando
                ui.label(
                    RichText::new(format!(
                        "Cola de Suspendidos / Esperando ({})",
                        self.sim.waiting.len()
                    ))
                    .size(14.0)
                    .strong()
                    .color(Color32::from_rgb(251, 191, 36)),
                );
                ui.add_space(4.0);

                let mut pid_to_resume: Option<u32> = None;
                egui::Frame::new()
                    .fill(Color32::from_rgb(19, 28, 49))
                    .corner_radius(CornerRadius::same(8))
                    .inner_margin(egui::Margin::same(8))
                    .stroke(Stroke::new(1.0_f32, Color32::from_rgb(45, 62, 92)))
                    .show(ui, |ui| {
                        if self.sim.waiting.is_empty() {
                            ui.label(
                                RichText::new("Sin procesos suspendidos.")
                                    .italics()
                                    .color(Color32::from_rgb(148, 163, 184)),
                            );
                        } else {
                            egui::ScrollArea::vertical()
                                .id_salt("waiting_scroll")
                                .max_height(110.0)
                                .show(ui, |ui| {
                                    for pcb in &self.sim.waiting {
                                        ui.horizontal(|ui| {
                                            let label = if pcb.allocated_mem_mb == 0 {
                                                format!(
                                                    "PID={} {} (espera RAM: {}MB)",
                                                    pcb.pid, pcb.name, pcb.mem_mb
                                                )
                                            } else if let Some(ticks) =
                                                self.waiting_io_ticks.get(&pcb.pid)
                                            {
                                                format!(
                                                    "PID={} {} (E/S: {}t)",
                                                    pcb.pid, pcb.name, ticks
                                                )
                                            } else {
                                                format!("PID={} {}", pcb.pid, pcb.name)
                                            };
                                            ui.label(
                                                RichText::new(label)
                                                    .monospace()
                                                    .color(Color32::from_rgb(253, 224, 71)),
                                            );
                                            ui.with_layout(
                                                egui::Layout::right_to_left(egui::Align::Center),
                                                |ui| {
                                                    if ui.small_button("Reanudar").clicked() {
                                                        pid_to_resume = Some(pcb.pid);
                                                    }
                                                },
                                            );
                                        });
                                    }
                                });
                        }
                    });
                if let Some(pid) = pid_to_resume {
                    match self.sim.resume_process(pid) {
                        Ok(()) => {
                            self.waiting_io_ticks.remove(&pid);
                            self.just_resumed_pids.insert(pid);
                            self.status_banner =
                                Some((true, format!("Proceso PID={pid} reanudado -> Listo.")));
                        }
                        Err(err) => self.status_banner = Some((false, err)),
                    }
                }

                ui.add_space(12.0);

                // 3. Historial de Eventos (Logger) con scroll automático
                let event_count = self.sim.logger.events().len();
                ui.label(
                    RichText::new(format!("Historial de Eventos — Logger ({event_count})"))
                        .size(14.0)
                        .strong()
                        .color(Color32::from_rgb(167, 139, 250)),
                );
                ui.add_space(4.0);

                egui::Frame::new()
                    .fill(Color32::from_rgb(10, 15, 28))
                    .corner_radius(CornerRadius::same(8))
                    .inner_margin(egui::Margin::same(8))
                    .stroke(Stroke::new(1.0_f32, Color32::from_rgb(45, 62, 92)))
                    .show(ui, |ui| {
                        egui::ScrollArea::vertical()
                            .id_salt("logger_scroll")
                            .stick_to_bottom(true)
                            .auto_shrink([false, false])
                            .show(ui, |ui| {
                                for ev in self.sim.logger.events() {
                                    let ts = format_timestamp(ev.ts);
                                    let pid_txt = ev
                                        .pid
                                        .map(|p| format!("P{p}"))
                                        .unwrap_or_else(|| "SYS".to_string());
                                    let color = if ev.action.contains("rechazada")
                                        || ev.action.contains("rechazados")
                                        || ev.action.contains("Conflicto")
                                        || ev.action.contains("INSEGURO")
                                        || ev.action.contains("denegada")
                                    {
                                        Color32::from_rgb(252, 165, 165)
                                    } else if ev.action.contains("Bloqueo E/S")
                                        || ev.action.contains("Suspendido")
                                        || ev.action.contains("Esperando RAM")
                                    {
                                        Color32::from_rgb(252, 211, 77)
                                    } else if ev.action.contains("Terminado")
                                        || ev.action.contains("liberados")
                                        || ev.action.contains("E/S completada")
                                        || ev.action.contains("Memoria liberada")
                                    {
                                        Color32::from_rgb(110, 231, 183)
                                    } else if ev.action.contains("Despachado")
                                        || ev.action.contains("Quantum")
                                        || ev.action.contains("Algoritmo")
                                    {
                                        Color32::from_rgb(125, 211, 252)
                                    } else {
                                        Color32::from_rgb(203, 213, 225)
                                    };

                                    ui.label(
                                        RichText::new(format!("[{ts}] ({pid_txt}) {}", ev.action))
                                            .monospace()
                                            .size(11.5)
                                            .color(color),
                                    );
                                }
                            });
                    });
            });
    }

    fn render_right_pcb_panel(&mut self, ctx: &egui::Context) {
        egui::CentralPanel::default()
            .frame(
                egui::Frame::new()
                    .fill(Color32::from_rgb(11, 16, 29))
                    .inner_margin(egui::Margin::same(14)),
            )
            .show(ctx, |ui| {
                ui.horizontal(|ui| {
                    ui.label(
                        RichText::new("Tabla de Procesos y Recursos (PCB)")
                            .size(16.0)
                            .strong()
                            .color(Color32::from_rgb(241, 245, 249)),
                    );
                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        let active_count = self.sim.active_processes().len();
                        let term_count = self.sim.terminated.len();
                        ui.label(
                            RichText::new(format!(
                                "Activos: {active_count}   |   Terminados: {term_count}"
                            ))
                            .monospace()
                            .color(Color32::from_rgb(148, 163, 184)),
                        );
                    });
                });

                ui.add_space(10.0);

                // Snapshot para renderizar sin conflictos de préstamo mutable
                let mut rows: Vec<Pcb> = Vec::new();
                if let Some(r) = &self.sim.running {
                    rows.push(r.clone());
                }
                rows.extend(self.sim.scheduler.ordered_ready_queue().into_iter().cloned());
                rows.extend(self.sim.waiting.iter().cloned());
                rows.extend(self.sim.terminated.iter().rev().cloned());

                enum RowAction {
                    Suspend(u32),
                    Resume(u32),
                    Kill(u32),
                }
                let mut pending_action: Option<RowAction> = None;

                egui::Frame::new()
                    .fill(Color32::from_rgb(17, 24, 39))
                    .corner_radius(CornerRadius::same(10))
                    .inner_margin(egui::Margin::same(10))
                    .stroke(Stroke::new(1.0_f32, Color32::from_rgb(45, 62, 92)))
                    .show(ui, |ui| {
                        egui::ScrollArea::both()
                            .id_salt("pcb_table_scroll")
                            .auto_shrink([false, false])
                            .show(ui, |ui| {
                                egui::Grid::new("pcb_grid")
                                    .striped(true)
                                    .spacing([14.0, 8.0])
                                    .min_col_width(54.0)
                                    .show(ui, |ui| {
                                        for header in [
                                            "PID",
                                            "Nombre",
                                            "Estado",
                                            "Prioridad",
                                            "Ráfaga restante (ms)",
                                            "Memoria (MB)",
                                            "Causa de salida",
                                            "Acciones",
                                        ] {
                                            ui.label(
                                                RichText::new(header)
                                                    .strong()
                                                    .color(Color32::from_rgb(148, 163, 184)),
                                            );
                                        }
                                        ui.end_row();

                                        if rows.is_empty() {
                                            ui.label("-");
                                            ui.label(
                                                RichText::new(
                                                    "No hay procesos. Usa '+ Crear Proceso' para generar o crear procesos.",
                                                )
                                                .italics()
                                                .color(Color32::from_rgb(148, 163, 184)),
                                            );
                                            ui.end_row();
                                        }

                                        for pcb in &rows {
                                            ui.label(
                                                RichText::new(format!("#{}", pcb.pid))
                                                    .monospace()
                                                    .strong(),
                                            );
                                            ui.label(RichText::new(&pcb.name).strong());

                                            let (st_label, st_color) = state_badge(pcb.state);
                                            ui.label(
                                                RichText::new(st_label)
                                                    .monospace()
                                                    .strong()
                                                    .color(st_color),
                                            );

                                            ui.label(
                                                RichText::new(format!("{}", pcb.priority)).monospace(),
                                            );

                                            ui.label(
                                                RichText::new(format!(
                                                    "{} / {} ms",
                                                    pcb.remaining_burst, pcb.cpu_burst
                                                ))
                                                .monospace(),
                                            );

                                            let mem_display = if pcb.state == ProcessState::Terminated {
                                                format!("0 MB (lib. {})", pcb.mem_mb)
                                            } else if pcb.state == ProcessState::Waiting
                                                && pcb.allocated_mem_mb == 0
                                            {
                                                format!("0 MB (espera {} MB)", pcb.mem_mb)
                                            } else {
                                                format!(
                                                    "{} MB ({} CPU)",
                                                    pcb.allocated_mem_mb, pcb.allocated_cpu
                                                )
                                            };
                                            ui.label(RichText::new(mem_display).monospace());

                                            let cause = pcb
                                                .exit_reason
                                                .as_ref()
                                                .map(ToString::to_string)
                                                .unwrap_or_else(|| "-".to_string());
                                            ui.label(
                                                RichText::new(cause)
                                                    .color(if pcb.exit_reason.is_some() {
                                                        Color32::from_rgb(196, 181, 253)
                                                    } else {
                                                        Color32::from_rgb(100, 116, 139)
                                                    }),
                                            );

                                            ui.horizontal(|ui| match pcb.state {
                                                ProcessState::Running | ProcessState::Ready => {
                                                    if ui
                                                        .add(
                                                            egui::Button::new("Suspender")
                                                                .fill(Color32::from_rgb(146, 64, 14)),
                                                        )
                                                        .clicked()
                                                    {
                                                        pending_action =
                                                            Some(RowAction::Suspend(pcb.pid));
                                                    }
                                                    if ui
                                                        .add(
                                                            egui::Button::new("Terminar")
                                                                .fill(Color32::from_rgb(153, 27, 27)),
                                                        )
                                                        .clicked()
                                                    {
                                                        pending_action =
                                                            Some(RowAction::Kill(pcb.pid));
                                                    }
                                                }
                                                ProcessState::Waiting => {
                                                    if ui
                                                        .add(
                                                            egui::Button::new("Reanudar")
                                                                .fill(Color32::from_rgb(21, 128, 61)),
                                                        )
                                                        .clicked()
                                                    {
                                                        pending_action =
                                                            Some(RowAction::Resume(pcb.pid));
                                                    }
                                                    if ui
                                                        .add(
                                                            egui::Button::new("Terminar")
                                                                .fill(Color32::from_rgb(153, 27, 27)),
                                                        )
                                                        .clicked()
                                                    {
                                                        pending_action =
                                                            Some(RowAction::Kill(pcb.pid));
                                                    }
                                                }
                                                ProcessState::New | ProcessState::Terminated => {
                                                    ui.label(
                                                        RichText::new("—")
                                                            .color(Color32::from_rgb(100, 116, 139)),
                                                    );
                                                }
                                            });
                                            ui.end_row();
                                        }
                                    });
                            });
                    });

                if let Some(action) = pending_action {
                    match action {
                        RowAction::Suspend(pid) => match self.sim.suspend_process(pid) {
                            Ok(()) => {
                                self.status_banner = Some((
                                    true,
                                    format!("Proceso PID={pid} suspendido (Waiting)."),
                                ));
                            }
                            Err(err) => self.status_banner = Some((false, err)),
                        },
                        RowAction::Resume(pid) => match self.sim.resume_process(pid) {
                            Ok(()) => {
                                self.waiting_io_ticks.remove(&pid);
                                self.just_resumed_pids.insert(pid);
                                self.status_banner = Some((
                                    true,
                                    format!("Proceso PID={pid} reanudado (Ready)."),
                                ));
                            }
                            Err(err) => self.status_banner = Some((false, err)),
                        },
                        RowAction::Kill(pid) => match self.sim.terminate(pid, ExitReason::UserKill) {
                            Ok(()) => {
                                self.waiting_io_ticks.remove(&pid);
                                self.just_resumed_pids.remove(&pid);
                                self.status_banner = Some((
                                    true,
                                    format!(
                                        "Proceso PID={pid} terminado (UserKill) y recursos liberados."
                                    ),
                                ));
                            }
                            Err(err) => self.status_banner = Some((false, err)),
                        },
                    }
                }
            });
    }

    fn render_create_modal(&mut self, ctx: &egui::Context) {
        if !self.show_create_modal {
            return;
        }
        let mut open = self.show_create_modal;
        egui::Window::new("Crear Nuevo Proceso (PCB)")
            .open(&mut open)
            .collapsible(false)
            .resizable(false)
            .anchor(egui::Align2::CENTER_CENTER, Vec2::ZERO)
            .show(ctx, |ui| {
                ui.set_min_width(340.0);
                let snap = self.sim.resource_snapshot();
                ui.label(
                    RichText::new(format!(
                        "Disponible en ResourcePool: {}/{} CPU  |  {} MB / {} MB RAM",
                        snap.cpu_cores_free,
                        snap.total_cpu_cores(),
                        snap.memory_free_mb,
                        snap.total_memory_mb()
                    ))
                    .monospace()
                    .size(11.5)
                    .color(Color32::from_rgb(148, 163, 184)),
                );
                ui.add_space(8.0);

                // Sección 1: Generador aleatorio de N procesos respetando límite de 4096 MB
                egui::Frame::new()
                    .fill(Color32::from_rgb(19, 28, 49))
                    .corner_radius(CornerRadius::same(8))
                    .inner_margin(egui::Margin::same(10))
                    .stroke(Stroke::new(1.0_f32, Color32::from_rgb(45, 62, 92)))
                    .show(ui, |ui| {
                        ui.label(
                            RichText::new("Generador Aleatorio de N Procesos (límite 4096 MB)")
                                .strong()
                                .color(Color32::from_rgb(56, 189, 248)),
                        );
                        ui.label(
                            RichText::new(
                                "Asigna nombre automático, prioridad (0–9), ráfaga (8–32 ms) y memoria (128–1024 MB).",
                            )
                            .size(11.5)
                            .color(Color32::from_rgb(148, 163, 184)),
                        );
                        ui.add_space(6.0);
                        ui.horizontal(|ui| {
                            ui.label("Cantidad N:");
                            ui.add(
                                egui::DragValue::new(&mut self.batch_count)
                                    .range(1..=30)
                                    .suffix(" procesos"),
                            );
                            if ui
                                .add(
                                    egui::Button::new(
                                        RichText::new(format!(
                                            "Generar {} Procesos",
                                            self.batch_count
                                        ))
                                        .strong(),
                                    )
                                    .fill(Color32::from_rgb(21, 128, 61)),
                                )
                                .clicked()
                            {
                                let n = self.batch_count;
                                self.generate_random_processes(n);
                            }
                        });
                    });

                ui.add_space(10.0);
                ui.separator();
                ui.add_space(6.0);
                ui.label(
                    RichText::new("Creación Manual Individual")
                        .strong()
                        .color(Color32::from_rgb(203, 213, 225)),
                );
                ui.add_space(4.0);

                egui::Grid::new("create_form_grid")
                    .num_columns(2)
                    .spacing([12.0, 8.0])
                    .show(ui, |ui| {
                        ui.label("Nombre:");
                        ui.add(
                            egui::TextEdit::singleline(&mut self.new_name)
                                .hint_text("ej. editor"),
                        );
                        ui.end_row();

                        ui.label("Prioridad (0=máx, 9=mín):");
                        ui.add(egui::DragValue::new(&mut self.new_priority).range(0..=9));
                        ui.end_row();

                        ui.label("Ráfaga CPU (ms):");
                        ui.add(
                            egui::DragValue::new(&mut self.new_burst)
                                .range(1..=500)
                                .suffix(" ms"),
                        );
                        ui.end_row();

                        ui.label("Memoria (MB):");
                        ui.add(
                            egui::DragValue::new(&mut self.new_mem_mb)
                                .range(1..=8192)
                                .suffix(" MB"),
                        );
                        ui.end_row();
                    });

                if let Some(err) = &self.create_error {
                    ui.add_space(8.0);
                    egui::Frame::new()
                        .fill(Color32::from_rgb(127, 29, 29))
                        .corner_radius(CornerRadius::same(6))
                        .inner_margin(egui::Margin::same(8))
                        .show(ui, |ui| {
                            ui.label(
                                RichText::new(format!("ALERTA DE RECURSO: {err}"))
                                    .color(Color32::from_rgb(254, 202, 202))
                                    .strong(),
                            );
                        });
                }

                ui.add_space(10.0);
                ui.horizontal(|ui| {
                    if ui
                        .add(
                            egui::Button::new(RichText::new("Crear Proceso").strong())
                                .fill(Color32::from_rgb(37, 99, 235)),
                        )
                        .clicked()
                    {
                        match self.sim.admit_or_wait_process(
                            &self.new_name,
                            self.new_priority,
                            self.new_burst,
                            self.new_mem_mb,
                        ) {
                            Ok((pid, ProcessState::Ready)) => {
                                self.status_banner = Some((
                                    true,
                                    format!(
                                        "Proceso '{}' creado (PID={pid}, {} MB) -> Ready.",
                                        self.new_name.trim(),
                                        self.new_mem_mb
                                    ),
                                ));
                                self.new_name.clear();
                                self.create_error = None;
                            }
                            Ok((pid, _)) => {
                                self.status_banner = Some((
                                    true,
                                    format!(
                                        "RAM llena: '{}' (PID={pid}, {} MB) quedó en Waiting hasta que se libere memoria.",
                                        self.new_name.trim(),
                                        self.new_mem_mb
                                    ),
                                ));
                                self.new_name.clear();
                                self.create_error = None;
                            }
                            Err(err) => {
                                self.create_error = Some(err.clone());
                                self.status_banner = Some((false, err));
                            }
                        }
                    }

                    if ui.button("Probar Conflicto (4500 MB)").clicked() {
                        match self
                            .sim
                            .admit_or_wait_process("proceso_pesado", 2, 20, 4500)
                        {
                            Ok(_) => self.create_error = None,
                            Err(err) => {
                                self.create_error = Some(err.clone());
                                self.status_banner = Some((false, err));
                            }
                        }
                    }
                });
            });
        self.show_create_modal = open;
    }

    fn render_bottom_telemetry_bar(&mut self, ctx: &egui::Context) {
        let (
            is_running,
            is_finished,
            cap,
            produced,
            consumed,
            max_occ,
            empty_sem,
            full_sem,
            buffer,
            p1_st,
            p2_st,
            c_st,
        ) = {
            let st = self.ipc_state.lock().unwrap();
            (
                st.running,
                st.finished,
                st.capacity,
                st.produced,
                st.consumed,
                st.max_occupancy,
                st.empty_sem,
                st.full_sem,
                st.buffer.clone(),
                st.producer_1_status.clone(),
                st.producer_2_status.clone(),
                st.consumer_status.clone(),
            )
        };

        egui::TopBottomPanel::bottom("bottom_ipc_bar")
            .frame(
                egui::Frame::new()
                    .fill(Color32::from_rgb(15, 23, 42))
                    .inner_margin(egui::Margin::symmetric(14, 8))
                    .stroke(Stroke::new(1.0_f32, Color32::from_rgb(38, 52, 77))),
            )
            .show(ctx, |ui| {
                ui.horizontal_wrapped(|ui| {
                    let status_tag = if is_running {
                        RichText::new("IPC Productor-Consumidor [EN VIVO]")
                            .strong()
                            .color(Color32::from_rgb(110, 231, 183))
                    } else if is_finished {
                        RichText::new(format!(
                            "IPC Productor-Consumidor [OK {produced}/{consumed} · máx {max_occ}/{cap} · sin condición de carrera]"
                        ))
                        .strong()
                        .color(Color32::from_rgb(167, 243, 208))
                    } else {
                        RichText::new("IPC Productor-Consumidor (arranca con Ejecutar Auto)")
                            .strong()
                            .color(Color32::from_rgb(148, 163, 184))
                    };
                    ui.label(status_tag);

                    ui.separator();
                    ui.label(RichText::new("Buffer:").color(Color32::from_rgb(148, 163, 184)));
                    for slot_idx in 0..cap {
                        let (fill, stroke, text, fg) = match buffer.get(slot_idx) {
                            Some(val) => (
                                Color32::from_rgb(6, 78, 59),
                                Stroke::new(1.0_f32, Color32::from_rgb(16, 185, 129)),
                                val.as_str(),
                                Color32::from_rgb(167, 243, 208),
                            ),
                            None => (
                                Color32::from_rgb(11, 16, 29),
                                Stroke::new(1.0_f32, Color32::from_rgb(51, 65, 85)),
                                "vacío",
                                Color32::from_rgb(100, 116, 139),
                            ),
                        };
                        egui::Frame::new()
                            .fill(fill)
                            .stroke(stroke)
                            .corner_radius(CornerRadius::same(4))
                            .inner_margin(egui::Margin::symmetric(8, 2))
                            .show(ui, |ui| {
                                ui.label(RichText::new(text).monospace().size(11.0).color(fg));
                            });
                    }

                    ui.separator();
                    ui.label(
                        RichText::new(format!(
                            "Semáforos empty={empty_sem}/{cap} full={full_sem}/{cap} | {produced} prod · {consumed} cons"
                        ))
                        .monospace()
                        .size(11.5)
                        .color(Color32::from_rgb(125, 211, 252)),
                    );
                });

                ui.add_space(4.0);
                ui.horizontal_wrapped(|ui| {
                    ui.label(
                        RichText::new(format!("Hilos: P1({p1_st}) · P2({p2_st}) · Cons({c_st})"))
                            .monospace()
                            .size(11.0)
                            .color(Color32::from_rgb(148, 163, 184)),
                    );
                    ui.separator();
                    let msg_txt = self
                        .last_ipc_message
                        .as_deref()
                        .unwrap_or("Sin mensajes mpsc aún (se envían durante Ejecutar Auto)");
                    ui.label(
                        RichText::new(format!("Canal mpsc: {msg_txt}"))
                            .monospace()
                            .size(11.0)
                            .color(Color32::from_rgb(165, 180, 252)),
                    );
                });
            });
    }
}

impl eframe::App for ProcessManagerApp {
    fn update(&mut self, ctx: &egui::Context, _frame: &mut eframe::Frame) {
        if self.auto_run {
            if self.last_tick.elapsed() >= Duration::from_millis(self.tick_interval_ms) {
                self.last_tick = Instant::now();
                self.execute_one_step(true);
            }
            ctx.request_repaint_after(Duration::from_millis(80));
        }

        let ipc_running = {
            let mut st = self.ipc_state.lock().unwrap();
            if st.finished && !st.logged_completion {
                st.logged_completion = true;
                self.sim.logger.log_event(
                    None,
                    None,
                    format!(
                        "IPC Productor-Consumidor finalizado: {}/{} ítems (máx {}/{}) — Sin condición de carrera",
                        st.produced, st.consumed, st.max_occupancy, st.capacity
                    ),
                );
            }
            st.running
        };
        if ipc_running {
            ctx.request_repaint_after(Duration::from_millis(60));
        }

        self.render_top_bar(ctx);
        self.render_bottom_telemetry_bar(ctx);
        self.render_left_panel(ctx);
        self.render_right_pcb_panel(ctx);
        self.render_create_modal(ctx);
    }
}

fn state_badge(state: ProcessState) -> (&'static str, Color32) {
    match state {
        ProcessState::New => ("New", Color32::from_rgb(148, 163, 184)),
        ProcessState::Ready => ("Ready", Color32::from_rgb(56, 189, 248)),
        ProcessState::Running => ("Running", Color32::from_rgb(16, 185, 129)),
        ProcessState::Waiting => ("Waiting", Color32::from_rgb(251, 191, 36)),
        ProcessState::Terminated => ("Terminated", Color32::from_rgb(167, 139, 250)),
    }
}

fn main() -> eframe::Result<()> {
    let options = eframe::NativeOptions {
        viewport: egui::ViewportBuilder::default()
            .with_title("Simulador de Gestión de Procesos")
            .with_inner_size([1240.0, 760.0])
            .with_min_inner_size([960.0, 620.0]),
        ..Default::default()
    };

    eframe::run_native(
        "Simulador de Gestión de Procesos",
        options,
        Box::new(|cc| {
            cc.egui_ctx.set_visuals(egui::Visuals::dark());
            Ok(Box::new(ProcessManagerApp::new()))
        }),
    )
}
