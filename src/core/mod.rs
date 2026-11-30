//! Capa del núcleo del simulador: procesos, planificación, recursos y orquestador [`Simulator`].

pub mod process;
pub mod resource;
pub mod scheduler;

use std::sync::{Arc, Mutex};

use crate::core::process::{ExitReason, Pcb, ProcessState};
use crate::core::resource::{BankerProcess, ResourcePool};
use crate::core::scheduler::{Algorithm, Scheduler};
use crate::ui::logger::Logger;

/// Especificación de un proceso para creación por lote.
#[derive(Debug, Clone)]
pub struct ProcessSpec {
    pub name: String,
    pub priority: u8,
    pub cpu_burst: u64,
    pub mem_mb: u32,
}

/// Resultado de crear varios procesos en un solo lote.
#[derive(Debug, Clone, Default)]
pub struct BatchCreateReport {
    pub created: Vec<(u32, String)>,
    pub failed: Vec<(String, String)>,
}

/// Resultado de ejecutar un paso de planificación en el simulador.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StepOutcome {
    /// No había procesos en ejecución ni en la cola de listos.
    Idle,
    /// Un proceso ejecutó durante un quantum y fue devuelto a la cola de listos.
    Preempted {
        pid: u32,
        name: String,
        used_ms: u64,
        remaining_ms: u64,
    },
    /// Un proceso finalizó su ráfaga de CPU de forma normal y liberó sus recursos.
    Completed {
        pid: u32,
        name: String,
        used_ms: u64,
        total_cpu_used_ms: u64,
    },
}

/// Orquestador central del simulador de gestor de procesos.
///
/// Integra el planificador (`Scheduler`), el pool de recursos compartido
/// (`Arc<Mutex<ResourcePool>>`), las listas de procesos activos/suspendidos/terminados
/// y el registro de eventos (`Logger`).
pub struct Simulator {
    pub scheduler: Scheduler,
    pub resources: Arc<Mutex<ResourcePool>>,
    pub logger: Logger,
    pub running: Option<Pcb>,
    pub waiting: Vec<Pcb>,
    pub terminated: Vec<Pcb>,
}

impl Simulator {
    /// Crea una nueva instancia del simulador con el algoritmo de planificación indicado.
    pub fn new(algorithm: Algorithm) -> Self {
        Self::with_resources(algorithm, ResourcePool::new())
    }

    /// Crea una instancia del simulador con un [`ResourcePool`] personalizado.
    pub fn with_resources(algorithm: Algorithm, pool: ResourcePool) -> Self {
        let scheduler = Scheduler::new(algorithm);
        let logger = Logger::new();
        logger.log_event(
            None,
            None,
            format!("Simulador iniciado ({})", scheduler.algorithm),
        );

        Self {
            scheduler,
            resources: Arc::new(Mutex::new(pool)),
            logger,
            running: None,
            waiting: Vec::new(),
            terminated: Vec::new(),
        }
    }

    /// Crea un proceso, valida/asigna su memoria desde [`ResourcePool`] y lo encola en `Ready`.
    pub fn create_process(
        &mut self,
        name: &str,
        priority: u8,
        cpu_burst: u64,
        mem_mb: u32,
    ) -> Result<u32, String> {
        let clean_name = name.trim();
        if clean_name.is_empty() {
            return Err("El nombre del proceso no puede estar vacío".to_string());
        }
        if cpu_burst == 0 {
            return Err("La ráfaga de CPU debe ser mayor que 0 ms".to_string());
        }
        if mem_mb == 0 {
            return Err("La memoria solicitada debe ser mayor que 0 MB".to_string());
        }

        // Reserva la memoria del proceso al admitirlo en el sistema.
        {
            let mut pool = self.resources.lock().unwrap();
            if let Err(err) = pool.request_memory(mem_mb) {
                self.logger.log_event(
                    None,
                    Some(clean_name),
                    format!("Creación rechazada -> {err}"),
                );
                return Err(err);
            }
        }

        let mut pcb = Pcb::new(clean_name, priority, cpu_burst, mem_mb);
        pcb.allocated_mem_mb = mem_mb;
        let pid = pcb.pid;

        pcb.transition(ProcessState::Ready)?;
        self.scheduler.enqueue(pcb);

        self.logger.log_event(
            Some(pid),
            Some(clean_name),
            format!("Creado -> Nuevo -> Listo (mem={}MB)", mem_mb),
        );

        Ok(pid)
    }

    /// Crea un proceso y lo admite en `Ready` si hay memoria libre; si no hay memoria libre
    /// en este momento (pero `mem_mb <= total_memory_mb`), lo deja en estado `Waiting`
    /// esperando a que se libere RAM. Solo rechaza si supera la capacidad física total.
    pub fn admit_or_wait_process(
        &mut self,
        name: &str,
        priority: u8,
        cpu_burst: u64,
        mem_mb: u32,
    ) -> Result<(u32, ProcessState), String> {
        let clean_name = name.trim();
        if clean_name.is_empty() {
            return Err("El nombre del proceso no puede estar vacío".to_string());
        }
        if cpu_burst == 0 {
            return Err("La ráfaga de CPU debe ser mayor que 0 ms".to_string());
        }
        if mem_mb == 0 {
            return Err("La memoria solicitada debe ser mayor que 0 MB".to_string());
        }

        let (total_mem, free_mem, allocated_now) = {
            let mut pool = self.resources.lock().unwrap();
            let total = pool.total_memory_mb();
            let free = pool.memory_free_mb;
            if mem_mb > total {
                let err = format!(
                    "Conflicto de recursos: memoria solicitada ({mem_mb} MB) excede la capacidad total del sistema ({total} MB)"
                );
                self.logger.log_event(
                    None,
                    Some(clean_name),
                    format!("Creación rechazada -> {err}"),
                );
                return Err(err);
            }
            let ok = pool.request_memory(mem_mb).is_ok();
            (total, free, ok)
        };

        let mut pcb = Pcb::new(clean_name, priority, cpu_burst, mem_mb);
        let pid = pcb.pid;

        if allocated_now {
            pcb.allocated_mem_mb = mem_mb;
            pcb.transition(ProcessState::Ready)?;
            self.scheduler.enqueue(pcb);
            self.logger.log_event(
                Some(pid),
                Some(clean_name),
                format!("Creado -> Nuevo -> Listo (mem={mem_mb}MB)"),
            );
            Ok((pid, ProcessState::Ready))
        } else {
            pcb.allocated_mem_mb = 0;
            pcb.state = ProcessState::Waiting;
            self.waiting.push(pcb);
            self.logger.log_event(
                Some(pid),
                Some(clean_name),
                format!(
                    "Esperando RAM -> Waiting (requiere {mem_mb}MB, libre: {free_mem}/{total_mem}MB)"
                ),
            );
            Ok((pid, ProcessState::Waiting))
        }
    }

    /// Intenta admitir en `Ready` a los procesos en `Waiting` que estaban esperando memoria
    /// (`allocated_mem_mb == 0`) ahora que hay RAM libre disponible.
    pub fn admit_waiting_memory_processes(&mut self) -> Vec<u32> {
        let mut admitted = Vec::new();
        let mut idx = 0;

        while idx < self.waiting.len() {
            let needs_initial_mem = self.waiting[idx].allocated_mem_mb == 0;
            if !needs_initial_mem {
                idx += 1;
                continue;
            }

            let req_mem = self.waiting[idx].mem_mb;
            let got_mem = self.resources.lock().unwrap().request_memory(req_mem).is_ok();
            if got_mem {
                let mut pcb = self.waiting.remove(idx);
                pcb.allocated_mem_mb = req_mem;
                let pid = pcb.pid;
                let name = pcb.name.clone();
                if pcb.resume().is_ok() {
                    self.scheduler.enqueue(pcb);
                    self.logger.log_event(
                        Some(pid),
                        Some(&name),
                        format!("Memoria liberada: asignados {req_mem}MB -> Waiting -> Listo"),
                    );
                    admitted.push(pid);
                } else {
                    self.resources.lock().unwrap().release_memory(req_mem);
                }
            } else {
                idx += 1;
            }
        }

        admitted
    }

    /// Crea un lote completo de procesos en una sola operación, registrando
    /// cuáles fueron admitidos y cuáles fueron rechazados (ej. por conflicto de memoria).
    pub fn create_process_batch(&mut self, specs: &[ProcessSpec]) -> BatchCreateReport {
        let mut report = BatchCreateReport::default();
        for spec in specs {
            match self.create_process(&spec.name, spec.priority, spec.cpu_burst, spec.mem_mb) {
                Ok(pid) => report.created.push((pid, spec.name.clone())),
                Err(err) => report.failed.push((spec.name.clone(), err)),
            }
        }
        self.logger.log_event(
            None,
            None,
            format!(
                "Creación por lote: {} creados, {} rechazados",
                report.created.len(),
                report.failed.len()
            ),
        );
        report
    }

    /// Despacha el siguiente proceso de la cola de listos a la CPU (`Ready -> Running`).
    pub fn dispatch_next(&mut self) -> Result<Option<u32>, String> {
        if let Some(current) = &self.running {
            return Err(format!(
                "La CPU ya está ocupada por PID={} ({})",
                current.pid, current.name
            ));
        }

        let Some(mut next) = self.scheduler.next_process() else {
            return Ok(None);
        };

        // Solicita 1 núcleo de CPU para ejecutar el proceso.
        {
            let mut pool = self.resources.lock().unwrap();
            if let Err(err) = pool.request_cpu(1) {
                let pid = next.pid;
                let name = next.name.clone();
                self.scheduler.enqueue(next);
                self.logger
                    .log_event(Some(pid), Some(&name), format!("Despacho bloqueado -> {err}"));
                return Err(err);
            }
        }

        next.transition(ProcessState::Running)?;
        next.allocated_cpu = 1;
        let pid = next.pid;
        let name = next.name.clone();
        let algo = self.scheduler.algorithm.clone();

        self.running = Some(next);
        self.logger.log_event(
            Some(pid),
            Some(&name),
            format!("Despachado -> Ejecutando ({algo})"),
        );

        Ok(Some(pid))
    }

    /// Ejecuta un paso de planificación según el algoritmo activo.
    ///
    /// - Si no hay proceso en CPU, despacha el siguiente proceso listo.
    /// - En `RoundRobin`, ejecuta hasta `quantum` ms y reencola si queda ráfaga restante.
    /// - En `FCFS`, `SJF` y `Priority`, ejecuta la ráfaga restante hasta completar el proceso.
    pub fn step(&mut self) -> Result<StepOutcome, String> {
        if self.running.is_none() && self.dispatch_next()?.is_none() {
            return Ok(StepOutcome::Idle);
        }

        let mut pcb = self
            .running
            .take()
            .expect("debe haber un proceso en ejecución tras dispatch_next");

        let slice = match self.scheduler.algorithm {
            Algorithm::RoundRobin { quantum } => quantum,
            Algorithm::Fcfs | Algorithm::Sjf | Algorithm::Priority => pcb.remaining_burst,
        };

        let used_ms = pcb.execute_for(slice)?;
        let pid = pcb.pid;
        let name = pcb.name.clone();

        if pcb.is_finished() {
            let total_cpu_used_ms = pcb.cpu_time_used;
            pcb.terminate(ExitReason::Normal)?;
            self.release_pcb_resources(&mut pcb);
            let released_mem = pcb.mem_mb;
            self.terminated.push(pcb);

            self.logger.log_event(
                Some(pid),
                Some(&name),
                format!("Terminado -> Normal ({total_cpu_used_ms}ms usados)"),
            );
            self.logger.log_event(
                Some(pid),
                Some(&name),
                format!("Recursos liberados: 1 CPU, {released_mem}MB"),
            );
            self.admit_waiting_memory_processes();

            Ok(StepOutcome::Completed {
                pid,
                name,
                used_ms,
                total_cpu_used_ms,
            })
        } else {
            let remaining_ms = pcb.remaining_burst;
            pcb.transition(ProcessState::Ready)?;
            if pcb.allocated_cpu > 0 {
                let cpu_to_release = pcb.allocated_cpu;
                self.resources.lock().unwrap().release_cpu(cpu_to_release);
                pcb.allocated_cpu = 0;
            }
            self.scheduler.enqueue(pcb);

            self.logger.log_event(
                Some(pid),
                Some(&name),
                format!(
                    "Quantum expirado ({used_ms}ms) -> Listo (restante: {remaining_ms}ms)"
                ),
            );

            Ok(StepOutcome::Preempted {
                pid,
                name,
                used_ms,
                remaining_ms,
            })
        }
    }

    /// Ejecuta pasos de planificación hasta vaciar la CPU y la cola de listos.
    pub fn run_all(&mut self) -> Result<Vec<StepOutcome>, String> {
        let mut outcomes = Vec::new();
        loop {
            match self.step()? {
                StepOutcome::Idle => break,
                outcome => outcomes.push(outcome),
            }
        }
        Ok(outcomes)
    }

    /// Suspende un proceso activo (`Running` o `Ready`) y lo mueve al estado `Waiting`.
    /// Si estaba ejecutando en CPU, libera el núcleo de CPU conservando su memoria.
    pub fn suspend_process(&mut self, pid: u32) -> Result<(), String> {
        if self.running.as_ref().is_some_and(|p| p.pid == pid) {
            let mut pcb = self.running.take().unwrap();
            pcb.suspend()?;
            if pcb.allocated_cpu > 0 {
                let cpu = pcb.allocated_cpu;
                self.resources.lock().unwrap().release_cpu(cpu);
                pcb.allocated_cpu = 0;
            }
            let name = pcb.name.clone();
            self.waiting.push(pcb);
            self.logger
                .log_event(Some(pid), Some(&name), "Suspendido -> Esperando");
            return Ok(());
        }

        if let Some(mut pcb) = self.scheduler.remove_by_pid(pid) {
            pcb.suspend()?;
            let name = pcb.name.clone();
            self.waiting.push(pcb);
            self.logger
                .log_event(Some(pid), Some(&name), "Suspendido (desde Listo) -> Esperando");
            return Ok(());
        }

        Err(format!(
            "No se encontró un proceso ejecutable o listo con PID={pid}"
        ))
    }

    /// Reanuda un proceso suspendido (`Waiting -> Ready`) y lo reencola en el planificador.
    /// Si estaba esperando asignación inicial de RAM, valida y asigna la memoria antes de reanudarlo.
    pub fn resume_process(&mut self, pid: u32) -> Result<(), String> {
        let Some(idx) = self.waiting.iter().position(|p| p.pid == pid) else {
            return Err(format!("No se encontró un proceso suspendido con PID={pid}"));
        };

        if self.waiting[idx].allocated_mem_mb == 0 {
            let req_mem = self.waiting[idx].mem_mb;
            let mut pool = self.resources.lock().unwrap();
            if let Err(err) = pool.request_memory(req_mem) {
                return Err(format!(
                    "No se puede reanudar PID={pid} aún -> {err}"
                ));
            }
            self.waiting[idx].allocated_mem_mb = req_mem;
        }

        let mut pcb = self.waiting.remove(idx);
        pcb.resume()?;
        let name = pcb.name.clone();
        self.scheduler.enqueue(pcb);
        self.logger
            .log_event(Some(pid), Some(&name), "Reanudado -> Listo");
        Ok(())
    }

    /// Termina un proceso registrando su [`ExitReason`] y liberando todos sus recursos asignados.
    pub fn terminate(&mut self, pid: u32, reason: ExitReason) -> Result<(), String> {
        let mut pcb = if self.running.as_ref().is_some_and(|p| p.pid == pid) {
            self.running.take().unwrap()
        } else if let Some(ready_pcb) = self.scheduler.remove_by_pid(pid) {
            ready_pcb
        } else if let Some(idx) = self.waiting.iter().position(|p| p.pid == pid) {
            self.waiting.remove(idx)
        } else {
            return Err(format!("No se encontró un proceso activo con PID={pid}"));
        };

        if let Err(err) = pcb.terminate(reason.clone()) {
            // Restaura el proceso si la terminación no fue válida (ej. Normal desde Ready).
            match pcb.state {
                ProcessState::Running => self.running = Some(pcb),
                ProcessState::Ready => self.scheduler.enqueue(pcb),
                ProcessState::Waiting => self.waiting.push(pcb),
                _ => {}
            }
            return Err(err);
        }

        let name = pcb.name.clone();
        let cpu_released = pcb.allocated_cpu;
        let mem_released = pcb.allocated_mem_mb;
        self.release_pcb_resources(&mut pcb);
        self.terminated.push(pcb);

        self.logger.log_event(
            Some(pid),
            Some(&name),
            format!("Terminado -> {reason}"),
        );
        self.logger.log_event(
            Some(pid),
            Some(&name),
            format!("Recursos liberados: {cpu_released} CPU, {mem_released}MB"),
        );
        self.admit_waiting_memory_processes();

        Ok(())
    }

    /// Cambia el algoritmo de planificación en caliente y reordena la cola de listos.
    /// Si había un proceso en ejecución, lo reencola temporalmente y despacha según la nueva política.
    pub fn change_algorithm(&mut self, algorithm: Algorithm) {
        let had_running = if let Some(mut current) = self.running.take() {
            let _ = current.transition(ProcessState::Ready);
            if current.allocated_cpu > 0 {
                let cpu = current.allocated_cpu;
                self.resources.lock().unwrap().release_cpu(cpu);
                current.allocated_cpu = 0;
            }
            self.scheduler.enqueue(current);
            true
        } else {
            false
        };

        self.scheduler.set_algorithm(algorithm);
        let active_algo = self.scheduler.algorithm.clone();
        self.logger.log_event(
            None,
            None,
            format!("Algoritmo cambiado a {active_algo}"),
        );

        if had_running {
            let _ = self.dispatch_next();
        }
    }

    /// Permite a un proceso activo solicitar recursos adicionales del pool, detectando conflictos.
    pub fn request_extra_resources(
        &mut self,
        pid: u32,
        cpu: u8,
        mem_mb: u32,
    ) -> Result<(), String> {
        let Some(pcb) = self.find_active_process_mut(pid) else {
            return Err(format!("No se encontró un proceso activo con PID={pid}"));
        };
        let name = pcb.name.clone();

        {
            let mut pool = self.resources.lock().unwrap();
            if let Err(err) = pool.request(cpu, mem_mb) {
                self.logger.log_event(
                    Some(pid),
                    Some(&name),
                    format!("Solicitud adicional rechazada -> {err}"),
                );
                return Err(err);
            }
        }

        let pcb = self.find_active_process_mut(pid).unwrap();
        pcb.allocated_cpu = pcb.allocated_cpu.saturating_add(cpu);
        pcb.allocated_mem_mb = pcb.allocated_mem_mb.saturating_add(mem_mb);
        pcb.mem_mb = pcb.mem_mb.saturating_add(mem_mb);

        self.logger.log_event(
            Some(pid),
            Some(&name),
            format!("Recursos asignados: +{cpu} CPU, +{mem_mb}MB"),
        );

        Ok(())
    }

    /// Declara la demanda máxima de recursos de un proceso activo para el Algoritmo del Banquero.
    pub fn set_process_max_demand(
        &mut self,
        pid: u32,
        max_cpu: u8,
        max_mem_mb: u32,
    ) -> Result<(), String> {
        let Some(pcb) = self.find_active_process_mut(pid) else {
            return Err(format!("No se encontró un proceso activo con PID={pid}"));
        };
        pcb.set_max_demand(max_cpu, max_mem_mb)?;
        let name = pcb.name.clone();
        self.logger.log_event(
            Some(pid),
            Some(&name),
            format!("Demanda máxima actualizada: {max_cpu} CPU, {max_mem_mb}MB"),
        );
        Ok(())
    }

    /// Verifica si el estado actual del sistema es seguro mediante el **Algoritmo del Banquero**.
    pub fn check_deadlock_safety(&self) -> Result<Vec<u32>, String> {
        let snapshot = self.banker_snapshot();
        let pool = self.resources.lock().unwrap();
        let result = pool.check_safe_state(&snapshot);
        match &result {
            Ok(seq) => self.logger.log_event(
                None,
                None,
                format!("Banquero: estado SEGURO -> secuencia {:?}", seq),
            ),
            Err(err) => self.logger.log_event(None, None, format!("Banquero: {err}")),
        }
        result
    }

    /// Solicita recursos adicionales evaluando primero con el **Algoritmo del Banquero**
    /// para prevenir interbloqueos. Si la solicitud lleva a estado inseguro, la rechaza.
    pub fn request_resources_safe(
        &mut self,
        pid: u32,
        cpu: u8,
        mem_mb: u32,
    ) -> Result<Vec<u32>, String> {
        let Some(pcb) = self.find_active_process_mut(pid) else {
            return Err(format!("No se encontró un proceso activo con PID={pid}"));
        };
        let name = pcb.name.clone();
        // Si el proceso no había declarado demanda máxima mayor, la ajusta solo si cabe en el sistema
        // únicamente cuando se pide explícitamente dentro de la demanda máxima declarada.
        let snapshot = self.banker_snapshot();
        let safe_sequence = {
            let pool = self.resources.lock().unwrap();
            match pool.evaluate_banker_request(&snapshot, pid, cpu, mem_mb) {
                Ok(seq) => seq,
                Err(err) => {
                    self.logger.log_event(Some(pid), Some(&name), err.clone());
                    return Err(err);
                }
            }
        };

        {
            let mut pool = self.resources.lock().unwrap();
            pool.request(cpu, mem_mb)?;
        }

        let pcb = self.find_active_process_mut(pid).unwrap();
        pcb.allocated_cpu = pcb.allocated_cpu.saturating_add(cpu);
        pcb.allocated_mem_mb = pcb.allocated_mem_mb.saturating_add(mem_mb);
        pcb.mem_mb = pcb.mem_mb.max(pcb.allocated_mem_mb);

        self.logger.log_event(
            Some(pid),
            Some(&name),
            format!(
                "Banquero APROBADO (+{cpu} CPU, +{mem_mb}MB) -> secuencia segura {:?}",
                safe_sequence
            ),
        );

        Ok(safe_sequence)
    }

    fn banker_snapshot(&self) -> Vec<BankerProcess> {
        self.active_processes()
            .into_iter()
            .map(|p| BankerProcess {
                pid: p.pid,
                allocated_cpu: p.allocated_cpu,
                allocated_mem_mb: p.allocated_mem_mb,
                max_cpu: p.max_cpu,
                max_mem_mb: p.max_mem_mb,
            })
            .collect()
    }

    /// Permite a un proceso activo liberar parte de sus recursos adicionales asignados.
    pub fn release_extra_resources(
        &mut self,
        pid: u32,
        cpu: u8,
        mem_mb: u32,
    ) -> Result<(), String> {
        let Some(pcb) = self.find_active_process_mut(pid) else {
            return Err(format!("No se encontró un proceso activo con PID={pid}"));
        };

        if pcb.allocated_cpu < cpu || pcb.allocated_mem_mb < mem_mb {
            return Err(format!(
                "El proceso PID={pid} no posee suficientes recursos asignados para liberar ({} CPU, {}MB)",
                cpu, mem_mb
            ));
        }

        pcb.allocated_cpu -= cpu;
        pcb.allocated_mem_mb -= mem_mb;
        pcb.mem_mb = pcb.mem_mb.saturating_sub(mem_mb);
        let name = pcb.name.clone();

        self.resources.lock().unwrap().release(cpu, mem_mb);
        self.logger.log_event(
            Some(pid),
            Some(&name),
            format!("Recursos liberados: {cpu} CPU, {mem_mb}MB"),
        );
        self.admit_waiting_memory_processes();

        Ok(())
    }

    /// Devuelve una instantánea del estado actual del pool de recursos.
    pub fn resource_snapshot(&self) -> ResourcePool {
        self.resources.lock().unwrap().clone()
    }

    /// Devuelve todos los procesos activos (en ejecución, listos en orden de despacho y esperando).
    pub fn active_processes(&self) -> Vec<&Pcb> {
        let mut procs = Vec::new();
        if let Some(running) = &self.running {
            procs.push(running);
        }
        procs.extend(self.scheduler.ordered_ready_queue());
        procs.extend(self.waiting.iter());
        procs
    }

    /// Busca cualquier proceso (activo o terminado) por su PID.
    pub fn find_process(&self, pid: u32) -> Option<&Pcb> {
        if let Some(running) = &self.running
            && running.pid == pid
        {
            return Some(running);
        }
        if let Some(ready) = self.scheduler.find_by_pid(pid) {
            return Some(ready);
        }
        if let Some(waiting) = self.waiting.iter().find(|p| p.pid == pid) {
            return Some(waiting);
        }
        self.terminated.iter().find(|p| p.pid == pid)
    }

    fn find_active_process_mut(&mut self, pid: u32) -> Option<&mut Pcb> {
        if self.running.as_ref().is_some_and(|p| p.pid == pid) {
            return self.running.as_mut();
        }
        if let Some(ready) = self.scheduler.find_by_pid_mut(pid) {
            return Some(ready);
        }
        self.waiting.iter_mut().find(|p| p.pid == pid)
    }

    fn release_pcb_resources(&self, pcb: &mut Pcb) {
        let cpu = pcb.allocated_cpu;
        let mem = pcb.allocated_mem_mb;
        if cpu > 0 || mem > 0 {
            self.resources.lock().unwrap().release(cpu, mem);
            pcb.allocated_cpu = 0;
            pcb.allocated_mem_mb = 0;
        }
    }
}
