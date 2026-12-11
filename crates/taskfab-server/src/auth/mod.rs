//! Authentication and authorization (TRANSPORT §6): tokens, identities, the role map, and
//! the table of the role each RPC needs.

pub mod identity;
pub mod roles;
pub mod tokens;

use std::sync::{Arc, RwLock};

use crate::error::ServerError;
use roles::{Role, RoleMap};
use tokens::TokenStore;

pub use identity::{CertField, Identity};

/// The RPCs of the `Engine` service.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Rpc {
    GetInfo,
    GetCatalogue,
    SubmitRun,
    CancelRun,
    GetRun,
    ListRuns,
    WaitRun,
    GetRunLogs,
    ListSchedules,
    GetSchedule,
    CreateSchedule,
    UpdateSchedule,
    DeleteSchedule,
    PauseSchedule,
    ResumeSchedule,
    TriggerSchedule,
    GetSnapshot,
    Subscribe,
    Shutdown,
}

impl Rpc {
    /// The role it needs (TRANSPORT §6.2).
    pub fn role(self) -> Role {
        match self {
            Self::GetInfo
            | Self::GetCatalogue
            | Self::GetRun
            | Self::ListRuns
            | Self::WaitRun
            | Self::GetRunLogs
            | Self::ListSchedules
            | Self::GetSchedule
            | Self::GetSnapshot
            | Self::Subscribe => Role::Observer,
            Self::SubmitRun
            | Self::CancelRun
            | Self::PauseSchedule
            | Self::ResumeSchedule
            | Self::TriggerSchedule => Role::Operator,
            Self::CreateSchedule | Self::UpdateSchedule | Self::DeleteSchedule | Self::Shutdown => {
                Role::Admin
            }
        }
    }

    /// Whether it changes the engine: it is audited when it succeeds too (TRANSPORT §6.3).
    pub fn is_mutating(self) -> bool {
        self.role() >= Role::Operator
    }

    /// Its name, as in the `.proto` file.
    pub fn name(self) -> &'static str {
        match self {
            Self::GetInfo => "GetInfo",
            Self::GetCatalogue => "GetCatalogue",
            Self::SubmitRun => "SubmitRun",
            Self::CancelRun => "CancelRun",
            Self::GetRun => "GetRun",
            Self::ListRuns => "ListRuns",
            Self::WaitRun => "WaitRun",
            Self::GetRunLogs => "GetRunLogs",
            Self::ListSchedules => "ListSchedules",
            Self::GetSchedule => "GetSchedule",
            Self::CreateSchedule => "CreateSchedule",
            Self::UpdateSchedule => "UpdateSchedule",
            Self::DeleteSchedule => "DeleteSchedule",
            Self::PauseSchedule => "PauseSchedule",
            Self::ResumeSchedule => "ResumeSchedule",
            Self::TriggerSchedule => "TriggerSchedule",
            Self::GetSnapshot => "GetSnapshot",
            Self::Subscribe => "Subscribe",
            Self::Shutdown => "Shutdown",
        }
    }

    /// Every RPC.
    pub const ALL: [Self; 19] = [
        Self::GetInfo,
        Self::GetCatalogue,
        Self::SubmitRun,
        Self::CancelRun,
        Self::GetRun,
        Self::ListRuns,
        Self::WaitRun,
        Self::GetRunLogs,
        Self::ListSchedules,
        Self::GetSchedule,
        Self::CreateSchedule,
        Self::UpdateSchedule,
        Self::DeleteSchedule,
        Self::PauseSchedule,
        Self::ResumeSchedule,
        Self::TriggerSchedule,
        Self::GetSnapshot,
        Self::Subscribe,
        Self::Shutdown,
    ];
}

/// The tokens and roles, swapped together by a reload.
#[derive(Debug, Clone, Default)]
pub(crate) struct AuthTables {
    pub(crate) tokens: TokenStore,
    pub(crate) roles: RoleMap,
}

/// The authentication state of a server: read on every call, replaced whole by
/// `reload_auth`, so that no call ever sees a token without its roles.
#[derive(Debug, Default)]
pub(crate) struct AuthState {
    tables: RwLock<Arc<AuthTables>>,
}

impl AuthState {
    pub(crate) fn new(tables: AuthTables) -> Self {
        Self {
            tables: RwLock::new(Arc::new(tables)),
        }
    }

    /// The current tables.
    pub(crate) fn current(&self) -> Arc<AuthTables> {
        match self.tables.read() {
            Ok(tables) => Arc::clone(&tables),
            Err(poisoned) => Arc::clone(&poisoned.into_inner()),
        }
    }

    /// Reads the token file and the role file again, validates both, then swaps them in
    /// one step. If either is invalid, neither changes.
    pub(crate) fn reload(&self) -> Result<(), ServerError> {
        let current = self.current();
        let tokens = match current.tokens.path() {
            Some(path) => TokenStore::from_file(path)?,
            None => current.tokens.clone(),
        };
        let roles = match current.roles.path() {
            Some(path) => RoleMap::from_file(path)?,
            None => current.roles.clone(),
        };
        let next = Arc::new(AuthTables { tokens, roles });
        match self.tables.write() {
            Ok(mut tables) => *tables = next,
            Err(poisoned) => *poisoned.into_inner() = next,
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_rpc_needs_the_role_of_the_table() {
        let observer: Vec<_> = Rpc::ALL
            .iter()
            .filter(|r| r.role() == Role::Observer)
            .collect();
        assert_eq!(observer.len(), 10);
        let admin: Vec<_> = Rpc::ALL
            .iter()
            .filter(|r| r.role() == Role::Admin)
            .map(|r| r.name())
            .collect();
        assert_eq!(
            admin,
            [
                "CreateSchedule",
                "UpdateSchedule",
                "DeleteSchedule",
                "Shutdown"
            ]
        );
        assert!(Rpc::SubmitRun.is_mutating() && !Rpc::Subscribe.is_mutating());
    }
}
