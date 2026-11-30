//! Bloque de Control de Proceso (PCB), máquina de estados y causas de terminación.

use std::fmt;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Instant;

static NEXT_PID: AtomicU32 = AtomicU32::new(1);

/// Estados posibles en el ciclo de vida de un proceso.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProcessState {
    New,
    Ready,
    Running,
    Waiting,
    Terminated,
}

impl fmt::Display for ProcessState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let label = match self {
            ProcessState::New => "Nuevo",
            ProcessState::Ready => "Listo",
            ProcessState::Running => "Ejecutando",
            ProcessState::Waiting => "Esperando",
            ProcessState::Terminated => "Terminado",
        };
        write!(f, "{label}")
    }
}

/// Causas registradas al terminar un proceso.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExitReason {
    Normal,
    Error(String),
    Deadlock,
    UserKill,
}

impl fmt::Display for ExitReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ExitReason::Normal => write!(f, "Normal"),
            ExitReason::Error(msg) => write!(f, "Error ({msg})"),
            ExitReason::Deadlock => write!(f, "Interbloqueo"),
            ExitReason::UserKill => write!(f, "Usuario"),
        }
    }
}

/// Bloque de Control de Proceso (Process Control Block).
#[derive(Debug, Clone)]
pub struct Pcb {
    pub pid: u32,
    pub name: String,
    pub state: ProcessState,
    /// Prioridad del proceso (`0` = mayor prioridad).
    pub priority: u8,
    /// Ráfaga total estimada de CPU en milisegundos.
    pub cpu_burst: u64,
    /// Ráfaga restante de CPU por ejecutar en milisegundos.
    pub remaining_burst: u64,
    /// Tiempo de CPU acumulado ya ejecutado en milisegundos.
    pub cpu_time_used: u64,
    /// Memoria solicitada por el proceso en MB.
    pub mem_mb: u32,
    /// Núcleos de CPU actualmente asignados al proceso.
    pub allocated_cpu: u8,
    /// Memoria actualmente asignada al proceso en MB.
    pub allocated_mem_mb: u32,
    /// Demanda máxima declarada de CPU para el Algoritmo del Banquero.
    pub max_cpu: u8,
    /// Demanda máxima declarada de memoria en MB para el Algoritmo del Banquero.
    pub max_mem_mb: u32,
    /// Causa de terminación cuando el proceso alcanza `Terminated`.
    pub exit_reason: Option<ExitReason>,
    pub created_at: Instant,
}

impl Pcb {
    /// Crea un nuevo PCB con PID único atómico y estado inicial `New`.
    pub fn new(name: &str, priority: u8, cpu_burst: u64, mem_mb: u32) -> Self {
        Self {
            pid: NEXT_PID.fetch_add(1, Ordering::SeqCst),
            name: name.to_string(),
            state: ProcessState::New,
            priority,
            cpu_burst,
            remaining_burst: cpu_burst,
            cpu_time_used: 0,
            mem_mb,
            allocated_cpu: 0,
            allocated_mem_mb: 0,
            max_cpu: 1,
            max_mem_mb: mem_mb,
            exit_reason: None,
            created_at: Instant::now(),
        }
    }

    /// Declara la demanda máxima de recursos del proceso para el Algoritmo del Banquero.
    pub fn set_max_demand(&mut self, max_cpu: u8, max_mem_mb: u32) -> Result<(), String> {
        if max_cpu < self.allocated_cpu || max_mem_mb < self.allocated_mem_mb {
            return Err(format!(
                "La demanda máxima ({max_cpu} CPU, {max_mem_mb} MB) no puede ser menor a lo ya asignado ({} CPU, {} MB)",
                self.allocated_cpu, self.allocated_mem_mb
            ));
        }
        self.max_cpu = max_cpu;
        self.max_mem_mb = max_mem_mb;
        Ok(())
    }

    /// Transiciona al siguiente estado validando estrictamente que el cambio sea legal
    /// según el diagrama de estados del PCB.
    pub fn transition(&mut self, next: ProcessState) -> Result<(), String> {
        use ProcessState::*;

        let legal = matches!(
            (&self.state, &next),
            (New, Ready)
                | (Ready, Running)
                | (Running, Ready)
                | (Running, Waiting)
                | (Running, Terminated)
                | (Waiting, Ready)
        );

        if legal {
            self.state = next;
            Ok(())
        } else {
            Err(format!("Transición ilegal: {:?} -> {:?}", self.state, next))
        }
    }

    /// Suspende el proceso llevándolo al estado `Waiting`.
    /// Permite suspender procesos en estado `Running` (vía `transition`) o `Ready`.
    pub fn suspend(&mut self) -> Result<(), String> {
        match self.state {
            ProcessState::Running => self.transition(ProcessState::Waiting),
            ProcessState::Ready => {
                self.state = ProcessState::Waiting;
                Ok(())
            }
            _ => Err(format!(
                "No se puede suspender el proceso PID={} desde el estado {}",
                self.pid, self.state
            )),
        }
    }

    /// Reanuda un proceso suspendido (`Waiting -> Ready`).
    pub fn resume(&mut self) -> Result<(), String> {
        self.transition(ProcessState::Ready)
    }

    /// Ejecuta hasta `ms` milisegundos de la ráfaga de CPU del proceso en estado `Running`.
    /// Devuelve el tiempo efectivamente consumido.
    pub fn execute_for(&mut self, ms: u64) -> Result<u64, String> {
        if self.state != ProcessState::Running {
            return Err(format!(
                "El proceso PID={} no está en estado Ejecutando (estado actual: {})",
                self.pid, self.state
            ));
        }

        let used = self.remaining_burst.min(ms);
        self.remaining_burst -= used;
        self.cpu_time_used += used;
        Ok(used)
    }

    /// Termina el proceso registrando la causa.
    ///
    /// - `ExitReason::Normal` exige la transición legal `Running -> Terminated`.
    /// - Las causas forzadas (`UserKill`, `Deadlock`, `Error`) permiten terminar
    ///   cualquier proceso activo (`New`, `Ready`, `Running` o `Waiting`).
    pub fn terminate(&mut self, reason: ExitReason) -> Result<(), String> {
        if self.state == ProcessState::Terminated {
            return Err(format!("El proceso PID={} ya está terminado", self.pid));
        }

        match &reason {
            ExitReason::Normal => {
                self.transition(ProcessState::Terminated)?;
            }
            ExitReason::UserKill | ExitReason::Deadlock | ExitReason::Error(_) => {
                if self.state == ProcessState::Running {
                    self.transition(ProcessState::Terminated)?;
                } else {
                    self.state = ProcessState::Terminated;
                }
            }
        }

        self.exit_reason = Some(reason);
        Ok(())
    }

    /// Indica si el proceso ya consumió toda su ráfaga de CPU.
    pub fn is_finished(&self) -> bool {
        self.remaining_burst == 0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pid_es_unico_y_creciente() {
        let p1 = Pcb::new("a", 1, 10, 64);
        let p2 = Pcb::new("b", 1, 10, 64);
        assert!(p2.pid > p1.pid);
        assert_eq!(p1.state, ProcessState::New);
    }

    #[test]
    fn transiciones_legales_e_ilegales() {
        let mut pcb = Pcb::new("worker", 2, 20, 128);
        assert!(pcb.transition(ProcessState::Running).is_err());
        assert!(pcb.transition(ProcessState::Terminated).is_err());

        assert!(pcb.transition(ProcessState::Ready).is_ok());
        assert!(pcb.transition(ProcessState::Waiting).is_err());
        assert!(pcb.transition(ProcessState::Running).is_ok());
        assert!(pcb.transition(ProcessState::Waiting).is_ok());
        assert!(pcb.transition(ProcessState::Running).is_err());
        assert!(pcb.transition(ProcessState::Ready).is_ok());
        assert!(pcb.transition(ProcessState::Running).is_ok());
        assert!(pcb.terminate(ExitReason::Normal).is_ok());
        assert_eq!(pcb.state, ProcessState::Terminated);
        assert_eq!(pcb.exit_reason, Some(ExitReason::Normal));
        assert!(pcb.transition(ProcessState::Ready).is_err());
    }

    #[test]
    fn terminacion_normal_requiere_estado_running_y_forzada_permite_ready() {
        let mut normal_pcb = Pcb::new("normal", 1, 10, 64);
        normal_pcb.transition(ProcessState::Ready).unwrap();
        assert!(normal_pcb.terminate(ExitReason::Normal).is_err());

        let mut forced_pcb = Pcb::new("forced", 1, 10, 64);
        forced_pcb.transition(ProcessState::Ready).unwrap();
        assert!(forced_pcb.terminate(ExitReason::UserKill).is_ok());
        assert_eq!(forced_pcb.state, ProcessState::Terminated);
        assert_eq!(forced_pcb.exit_reason, Some(ExitReason::UserKill));
    }
}
