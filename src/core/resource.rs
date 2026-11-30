//! Pool de recursos limitados del sistema (CPU y memoria) y Algoritmo del Banquero
//! para prevención y detección de estados inseguros (interbloqueos).

/// Capacidad predeterminada de núcleos de CPU del sistema simulado.
pub const DEFAULT_CPU_CORES: u8 = 1;
/// Capacidad predeterminada de memoria RAM en MB (4 GB).
pub const DEFAULT_MEMORY_MB: u32 = 4096;

/// Instantánea de asignación y demanda máxima de un proceso para el Algoritmo del Banquero.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BankerProcess {
    pub pid: u32,
    pub allocated_cpu: u8,
    pub allocated_mem_mb: u32,
    pub max_cpu: u8,
    pub max_mem_mb: u32,
}

impl BankerProcess {
    /// Necesidad restante de CPU (`Need = Max - Allocation`).
    pub fn need_cpu(&self) -> u8 {
        self.max_cpu.saturating_sub(self.allocated_cpu)
    }

    /// Necesidad restante de memoria en MB (`Need = Max - Allocation`).
    pub fn need_mem_mb(&self) -> u32 {
        self.max_mem_mb.saturating_sub(self.allocated_mem_mb)
    }
}

/// Pool de recursos limitados (CPU y memoria) con verificación de conflictos
/// y comprobación de estado seguro mediante el Algoritmo del Banquero.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResourcePool {
    pub cpu_cores_free: u8,
    pub memory_free_mb: u32,
    total_cpu_cores: u8,
    total_memory_mb: u32,
}

impl ResourcePool {
    /// Inicializa el pool con 1 núcleo de CPU y 4096 MB (4 GB) de memoria libres.
    pub fn new() -> Self {
        Self::with_capacity(DEFAULT_CPU_CORES, DEFAULT_MEMORY_MB)
    }

    /// Inicializa el pool con capacidades personalizadas de CPU y memoria.
    pub fn with_capacity(cpu_cores: u8, memory_mb: u32) -> Self {
        Self {
            cpu_cores_free: cpu_cores,
            memory_free_mb: memory_mb,
            total_cpu_cores: cpu_cores,
            total_memory_mb: memory_mb,
        }
    }

    /// Capacidad total de núcleos de CPU configurada en el sistema.
    pub fn total_cpu_cores(&self) -> u8 {
        self.total_cpu_cores
    }

    /// Capacidad total de memoria en MB configurada en el sistema.
    pub fn total_memory_mb(&self) -> u32 {
        self.total_memory_mb
    }

    /// Memoria actualmente en uso en MB.
    pub fn memory_used_mb(&self) -> u32 {
        self.total_memory_mb.saturating_sub(self.memory_free_mb)
    }

    /// Núcleos de CPU actualmente en uso.
    pub fn cpu_cores_used(&self) -> u8 {
        self.total_cpu_cores.saturating_sub(self.cpu_cores_free)
    }

    /// Comprueba sin mutar si el pool puede satisfacer la solicitud de recursos.
    pub fn can_allocate(&self, cpu: u8, mem_mb: u32) -> bool {
        self.cpu_cores_free >= cpu && self.memory_free_mb >= mem_mb
    }

    /// Solicita CPU y memoria de forma atómica; si algún recurso es insuficiente
    /// detecta el conflicto, devuelve un error descriptivo y no modifica el estado.
    pub fn request(&mut self, cpu: u8, mem_mb: u32) -> Result<(), String> {
        if self.cpu_cores_free < cpu {
            return Err(format!(
                "Conflicto de recursos: CPU no disponible (solicitado: {}, libre: {})",
                cpu, self.cpu_cores_free
            ));
        }
        if self.memory_free_mb < mem_mb {
            return Err(format!(
                "Conflicto de recursos: memoria insuficiente (solicitado: {} MB, libre: {} MB)",
                mem_mb, self.memory_free_mb
            ));
        }
        self.cpu_cores_free -= cpu;
        self.memory_free_mb -= mem_mb;
        Ok(())
    }

    /// Solicita únicamente núcleos de CPU.
    pub fn request_cpu(&mut self, cpu: u8) -> Result<(), String> {
        self.request(cpu, 0)
    }

    /// Solicita únicamente memoria en MB.
    pub fn request_memory(&mut self, mem_mb: u32) -> Result<(), String> {
        self.request(0, mem_mb)
    }

    /// Libera CPU y memoria sin superar las capacidades totales del pool.
    pub fn release(&mut self, cpu: u8, mem_mb: u32) {
        self.cpu_cores_free = self
            .cpu_cores_free
            .saturating_add(cpu)
            .min(self.total_cpu_cores);
        self.memory_free_mb = self
            .memory_free_mb
            .saturating_add(mem_mb)
            .min(self.total_memory_mb);
    }

    /// Libera únicamente núcleos de CPU.
    pub fn release_cpu(&mut self, cpu: u8) {
        self.release(cpu, 0);
    }

    /// Libera únicamente memoria en MB.
    pub fn release_memory(&mut self, mem_mb: u32) {
        self.release(0, mem_mb);
    }

    /// Ejecuta el **Algoritmo de Seguridad del Banquero** sobre el conjunto de procesos activos.
    ///
    /// - Devuelve `Ok(secuencia_segura)` con el orden de PIDs que garantiza que todos
    ///   los procesos pueden finalizar sin interbloqueo.
    /// - Devuelve `Err(...)` si el sistema está en **estado inseguro** (riesgo de interbloqueo),
    ///   indicando los PIDs que no podrían completar su demanda máxima.
    pub fn check_safe_state(&self, processes: &[BankerProcess]) -> Result<Vec<u32>, String> {
        let mut work_cpu = self.cpu_cores_free;
        let mut work_mem = self.memory_free_mb;
        let mut finished = vec![false; processes.len()];
        let mut safe_sequence = Vec::with_capacity(processes.len());

        loop {
            let mut progressed = false;
            for (idx, proc_info) in processes.iter().enumerate() {
                if finished[idx] {
                    continue;
                }
                if proc_info.need_cpu() <= work_cpu && proc_info.need_mem_mb() <= work_mem {
                    work_cpu = work_cpu
                        .saturating_add(proc_info.allocated_cpu)
                        .min(self.total_cpu_cores);
                    work_mem = work_mem
                        .saturating_add(proc_info.allocated_mem_mb)
                        .min(self.total_memory_mb);
                    finished[idx] = true;
                    safe_sequence.push(proc_info.pid);
                    progressed = true;
                }
            }
            if !progressed {
                break;
            }
        }

        if finished.iter().all(|&f| f) {
            Ok(safe_sequence)
        } else {
            let blocked: Vec<String> = processes
                .iter()
                .enumerate()
                .filter(|(i, _)| !finished[*i])
                .map(|(_, p)| format!("PID={}", p.pid))
                .collect();
            Err(format!(
                "Estado INSEGURO (riesgo de interbloqueo): no hay secuencia segura para [{}]",
                blocked.join(", ")
            ))
        }
    }

    /// Evalúa una solicitud de recursos mediante el **Algoritmo del Banquero** sin mutar el pool.
    ///
    /// Simula la asignación y verifica si el estado resultante sigue siendo seguro.
    pub fn evaluate_banker_request(
        &self,
        processes: &[BankerProcess],
        target_pid: u32,
        req_cpu: u8,
        req_mem_mb: u32,
    ) -> Result<Vec<u32>, String> {
        let mut simulated_procs = processes.to_vec();
        let Some(target) = simulated_procs.iter_mut().find(|p| p.pid == target_pid) else {
            return Err(format!(
                "Banquero: no se encontró el proceso activo PID={target_pid}"
            ));
        };

        if req_cpu > target.need_cpu() || req_mem_mb > target.need_mem_mb() {
            return Err(format!(
                "Banquero: solicitud ({req_cpu} CPU, {req_mem_mb} MB) excede la necesidad máxima declarada del proceso PID={target_pid} ({} CPU, {} MB)",
                target.need_cpu(),
                target.need_mem_mb()
            ));
        }

        if !self.can_allocate(req_cpu, req_mem_mb) {
            return Err(format!(
                "Conflicto de recursos: disponibles ({} CPU, {} MB), solicitados ({req_cpu} CPU, {req_mem_mb} MB)",
                self.cpu_cores_free, self.memory_free_mb
            ));
        }

        let mut simulated_pool = self.clone();
        simulated_pool.request(req_cpu, req_mem_mb)?;
        target.allocated_cpu = target.allocated_cpu.saturating_add(req_cpu);
        target.allocated_mem_mb = target.allocated_mem_mb.saturating_add(req_mem_mb);

        simulated_pool
            .check_safe_state(&simulated_procs)
            .map_err(|err| format!("Solicitud denegada por Algoritmo del Banquero -> {err}"))
    }
}

impl Default for ResourcePool {
    fn default() -> Self {
        Self::new()
    }
}
