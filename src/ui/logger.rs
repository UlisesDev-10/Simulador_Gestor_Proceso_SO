//! Registro cronológico de eventos del simulador desacoplado mediante canal `mpsc`.

use std::sync::mpsc::{self, Receiver, Sender};
use std::time::{Duration, Instant};

/// Evento registrado por el simulador con marca temporal relativa al inicio de la sesión.
#[derive(Debug, Clone)]
pub struct Event {
    pub ts: Duration,
    pub pid: Option<u32>,
    pub process_name: Option<String>,
    pub action: String,
}

/// Formatea una [`Duration`] como `HH:MM:SS.mmm`.
pub fn format_timestamp(ts: Duration) -> String {
    let total_secs = ts.as_secs();
    let hours = total_secs / 3600;
    let minutes = (total_secs % 3600) / 60;
    let seconds = total_secs % 60;
    let millis = ts.subsec_millis();
    format!("{hours:02}:{minutes:02}:{seconds:02}.{millis:03}")
}

/// Logger de eventos desacoplado sobre un canal `mpsc` interno.
pub struct Logger {
    started_at: Instant,
    sender: Sender<Event>,
    receiver: Receiver<Event>,
    history: Vec<Event>,
}

impl Logger {
    /// Crea un nuevo logger con su canal `mpsc` interno.
    pub fn new() -> Self {
        let (sender, receiver) = mpsc::channel();
        Self {
            started_at: Instant::now(),
            sender,
            receiver,
            history: Vec::new(),
        }
    }

    /// Envía un nuevo evento al canal del logger sin bloquear por E/S de terminal.
    pub fn log_event(
        &self,
        pid: Option<u32>,
        process_name: Option<&str>,
        action: impl Into<String>,
    ) {
        let event = Event {
            ts: self.started_at.elapsed(),
            pid,
            process_name: process_name.map(str::to_string),
            action: action.into(),
        };
        let _ = self.sender.send(event);
    }

    /// Drena los eventos pendientes del canal hacia el historial en memoria.
    pub fn flush(&mut self) {
        while let Ok(event) = self.receiver.try_recv() {
            self.history.push(event);
        }
    }

    /// Devuelve el historial completo de eventos acumulados.
    pub fn events(&mut self) -> &[Event] {
        self.flush();
        &self.history
    }

    /// Genera una tabla cronológica legible con el historial de eventos.
    pub fn format_log_table(&mut self) -> String {
        self.flush();
        let event_width = self
            .history
            .iter()
            .map(|ev| ev.action.chars().count())
            .max()
            .unwrap_or(40)
            .max(40);
        let border = format!(
            "+--------------+------+------------------+-{}-+",
            "-".repeat(event_width)
        );
        let mut out = String::new();
        out.push_str(&border);
        out.push('\n');
        out.push_str(&format!(
            "| {:<12} | {:<4} | {:<16} | {:<event_width$} |\n",
            "Timestamp", "PID", "Proceso", "Evento"
        ));
        out.push_str(&border);
        out.push('\n');

        if self.history.is_empty() {
            let empty_width = 12 + 3 + 4 + 3 + 16 + 3 + event_width;
            out.push_str(&format!(
                "| {:<empty_width$} |\n",
                "(Sin eventos registrados aún)"
            ));
        } else {
            for ev in &self.history {
                let ts = format_timestamp(ev.ts);
                let pid_str = ev
                    .pid
                    .map(|p| p.to_string())
                    .unwrap_or_else(|| "-".to_string());
                let name_str = ev.process_name.as_deref().unwrap_or("-");
                out.push_str(&format!(
                    "| {:<12} | {:<4} | {:<16} | {:<event_width$} |\n",
                    ts,
                    pid_str,
                    truncate(name_str, 16),
                    ev.action
                ));
            }
        }

        out.push_str(&border);
        out
    }

    /// Imprime el historial de eventos en salida estándar.
    pub fn print_log(&mut self) {
        println!("{}", self.format_log_table());
    }
}

impl Default for Logger {
    fn default() -> Self {
        Self::new()
    }
}

fn truncate(s: &str, max_chars: usize) -> String {
    let mut chars = s.chars();
    let collected: String = chars.by_ref().take(max_chars).collect();
    if chars.next().is_some() && max_chars > 3 {
        let prefix: String = s.chars().take(max_chars - 3).collect();
        format!("{prefix}...")
    } else {
        collected
    }
}
