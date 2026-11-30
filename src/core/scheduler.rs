//! Planificador de procesos y algoritmos de planificación (FCFS, SJF, Round Robin, Priority).

use std::collections::VecDeque;
use std::fmt;

use crate::core::process::{Pcb, ProcessState};

/// Algoritmos de planificación soportados por el simulador.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Algorithm {
    Fcfs,
    Sjf,
    RoundRobin { quantum: u64 },
    Priority,
}

impl fmt::Display for Algorithm {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Algorithm::Fcfs => write!(f, "FCFS"),
            Algorithm::Sjf => write!(f, "SJF"),
            Algorithm::RoundRobin { quantum } => write!(f, "Round Robin (quantum={quantum}ms)"),
            Algorithm::Priority => write!(f, "Por prioridad"),
        }
    }
}

/// Planificador con cola de listos (`VecDeque<Pcb>`) y algoritmo activo.
pub struct Scheduler {
    pub algorithm: Algorithm,
    pub ready_queue: VecDeque<Pcb>,
}

impl Scheduler {
    /// Crea un planificador vacío con el algoritmo especificado.
    /// Si el algoritmo es `RoundRobin` con `quantum == 0`, ajusta el quantum mínimo a `1`.
    pub fn new(algorithm: Algorithm) -> Self {
        Self {
            algorithm: Self::normalize_algorithm(algorithm),
            ready_queue: VecDeque::new(),
        }
    }

    fn normalize_algorithm(algorithm: Algorithm) -> Algorithm {
        match algorithm {
            Algorithm::RoundRobin { quantum: 0 } => Algorithm::RoundRobin { quantum: 1 },
            other => other,
        }
    }

    /// Cambia el algoritmo activo y reordena la cola de listos automáticamente.
    pub fn set_algorithm(&mut self, algorithm: Algorithm) {
        self.algorithm = Self::normalize_algorithm(algorithm);
        self.reorder_ready_queue();
    }

    /// Reordena la cola de listos para reflejar el orden de despacho del algoritmo activo.
    pub fn reorder_ready_queue(&mut self) {
        let mut items: Vec<Pcb> = self.ready_queue.drain(..).collect();
        match self.algorithm {
            Algorithm::Sjf => items.sort_by_key(|p| (p.remaining_burst, p.pid)),
            Algorithm::Priority => items.sort_by_key(|p| (p.priority, p.pid)),
            Algorithm::Fcfs | Algorithm::RoundRobin { .. } => {}
        }
        self.ready_queue = VecDeque::from(items);
    }

    /// Transiciona el proceso a `Ready` (si aún no lo está) y lo encola en la cola de listos.
    pub fn enqueue(&mut self, mut pcb: Pcb) {
        if pcb.state != ProcessState::Ready {
            let _ = pcb.transition(ProcessState::Ready);
        }
        self.ready_queue.push_back(pcb);
    }

    /// Devuelve el siguiente proceso a ejecutar extrayéndolo de la cola de listos
    /// según el algoritmo activo.
    pub fn next_process(&mut self) -> Option<Pcb> {
        match &self.algorithm {
            Algorithm::Fcfs | Algorithm::RoundRobin { .. } => self.ready_queue.pop_front(),
            Algorithm::Sjf => {
                let idx = self
                    .ready_queue
                    .iter()
                    .enumerate()
                    .min_by_key(|(_, p)| p.remaining_burst)
                    .map(|(i, _)| i)?;
                self.ready_queue.remove(idx)
            }
            Algorithm::Priority => {
                let idx = self
                    .ready_queue
                    .iter()
                    .enumerate()
                    .min_by_key(|(_, p)| p.priority)
                    .map(|(i, _)| i)?;
                self.ready_queue.remove(idx)
            }
        }
    }

    /// Devuelve referencias a los procesos listos en el orden en que serían despachados.
    pub fn ordered_ready_queue(&self) -> Vec<&Pcb> {
        let mut items: Vec<&Pcb> = self.ready_queue.iter().collect();
        match self.algorithm {
            Algorithm::Sjf => items.sort_by_key(|p| p.remaining_burst),
            Algorithm::Priority => items.sort_by_key(|p| p.priority),
            Algorithm::Fcfs | Algorithm::RoundRobin { .. } => {}
        }
        items
    }

    /// Extrae un proceso específico de la cola de listos por su PID.
    pub fn remove_by_pid(&mut self, pid: u32) -> Option<Pcb> {
        let idx = self.ready_queue.iter().position(|p| p.pid == pid)?;
        self.ready_queue.remove(idx)
    }

    /// Busca un proceso en la cola de listos por su PID.
    pub fn find_by_pid(&self, pid: u32) -> Option<&Pcb> {
        self.ready_queue.iter().find(|p| p.pid == pid)
    }

    /// Busca un proceso mutable en la cola de listos por su PID.
    pub fn find_by_pid_mut(&mut self, pid: u32) -> Option<&mut Pcb> {
        self.ready_queue.iter_mut().find(|p| p.pid == pid)
    }

    /// Devuelve el quantum configurado si el algoritmo activo es `RoundRobin`.
    pub fn quantum(&self) -> Option<u64> {
        match self.algorithm {
            Algorithm::RoundRobin { quantum } => Some(quantum),
            _ => None,
        }
    }

    /// Cantidad de procesos actualmente en la cola de listos.
    pub fn len(&self) -> usize {
        self.ready_queue.len()
    }

    /// Indica si la cola de listos está vacía.
    pub fn is_empty(&self) -> bool {
        self.ready_queue.is_empty()
    }
}
