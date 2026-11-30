//! Simulador de Gestor de Procesos para Sistemas Operativos.
//!
//! Arquitectura modular en tres capas:
//! - [`core`]: PCB, máquina de estados, planificación, recursos y [`Simulator`].
//! - [`ipc`]: Comunicación (canales `mpsc`) y sincronización (`Semaphore`).
//! - [`ui`]: Interfaz de línea de comandos y registro de eventos.

pub mod core;
pub mod ipc;
pub mod ui;

pub use core::Simulator;
