//! Comunicación entre procesos basada en canales `std::sync::mpsc`.

use std::sync::mpsc::{self, Receiver, RecvError, RecvTimeoutError, SendError, Sender, TryRecvError};
use std::time::Duration;

/// Mensaje intercambiado entre procesos simulados.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Message {
    pub from_pid: u32,
    pub to_pid: Option<u32>,
    pub payload: String,
}

impl Message {
    /// Crea un nuevo mensaje dirigido a un PID específico o de difusión (`None`).
    pub fn new(from_pid: u32, to_pid: Option<u32>, payload: impl Into<String>) -> Self {
        Self {
            from_pid,
            to_pid,
            payload: payload.into(),
        }
    }
}

/// Extremo emisor clonable para permitir múltiples productores (`mpsc`).
#[derive(Clone)]
pub struct IpcSender {
    sender: Sender<Message>,
}

impl IpcSender {
    /// Envía un mensaje al receptor asociado.
    pub fn send(&self, msg: Message) -> Result<(), SendError<Message>> {
        self.sender.send(msg)
    }
}

/// Canal de comunicación entre procesos (`multiple producer, single consumer`).
pub struct IpcChannel {
    sender: Sender<Message>,
    receiver: Receiver<Message>,
}

impl IpcChannel {
    /// Crea un nuevo canal `mpsc` para mensajería entre procesos.
    pub fn new() -> Self {
        let (sender, receiver) = mpsc::channel();
        Self { sender, receiver }
    }

    /// Devuelve un emisor clonable (`IpcSender`) para compartir con otros hilos/procesos.
    pub fn sender(&self) -> IpcSender {
        IpcSender {
            sender: self.sender.clone(),
        }
    }

    /// Envía un mensaje a través del canal.
    pub fn send(&self, msg: Message) -> Result<(), SendError<Message>> {
        self.sender.send(msg)
    }

    /// Recibe un mensaje bloqueando hasta que haya uno disponible.
    pub fn recv(&self) -> Result<Message, RecvError> {
        self.receiver.recv()
    }

    /// Intenta recibir un mensaje sin bloquear.
    pub fn try_recv(&self) -> Result<Message, TryRecvError> {
        self.receiver.try_recv()
    }

    /// Recibe un mensaje esperando como máximo `timeout`.
    pub fn recv_timeout(&self, timeout: Duration) -> Result<Message, RecvTimeoutError> {
        self.receiver.recv_timeout(timeout)
    }

    /// Drena todos los mensajes actualmente en cola sin bloquear.
    pub fn drain(&self) -> Vec<Message> {
        let mut messages = Vec::new();
        while let Ok(msg) = self.receiver.try_recv() {
            messages.push(msg);
        }
        messages
    }
}

impl Default for IpcChannel {
    fn default() -> Self {
        Self::new()
    }
}
