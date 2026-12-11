use std::ffi::c_void;
use std::sync::Arc;
use std::sync::Condvar;
use std::sync::Mutex;

use crate::credentials::CredentialError;
use crate::credentials::CredentialFuture;
use crate::credentials::MaichatCredentials;

/// Host writes at most capacity bytes and sets written length. Status0=success,
/// 1=temporarily unavailable,2=revoked,3=canceled. No token enters command JSON.
pub type CredentialCallback =
    unsafe extern "C" fn(u64, u32, *mut u8, usize, *mut usize, *mut c_void) -> i32;
/// Same lifetime/status contract, with a non-secret host credential binding.
/// Only the host's immutable approved route table can select this value.
pub type RoutedCredentialCallback = unsafe extern "C" fn(
    u64,
    *const u8,
    usize,
    u32,
    *mut u8,
    usize,
    *mut usize,
    *mut c_void,
) -> i32;
#[derive(Clone, Copy)]
pub(crate) enum CredentialCallbackKind {
    Legacy(CredentialCallback),
    Routed(RoutedCredentialCallback),
}

struct State {
    enabled: bool,
    active: usize,
}
pub(crate) struct NativeCredentials {
    callback: CredentialCallbackKind,
    context: usize,
    generation: u64,
    state: Mutex<State>,
    wake: Condvar,
}
struct Active(Arc<NativeCredentials>);
impl Drop for Active {
    fn drop(&mut self) {
        if let Ok(mut state) = self.0.state.lock() {
            state.active -= 1;
            self.0.wake.notify_all();
        }
    }
}
impl NativeCredentials {
    pub(crate) fn new(
        callback: CredentialCallbackKind,
        context: *mut c_void,
        generation: u64,
    ) -> Arc<Self> {
        Arc::new(Self {
            callback,
            context: context as usize,
            generation,
            state: Mutex::new(State {
                enabled: true,
                active: 0,
            }),
            wake: Condvar::new(),
        })
    }
    pub(crate) fn is_routed(&self) -> bool {
        matches!(self.callback, CredentialCallbackKind::Routed(_))
    }
    fn call(self: Arc<Self>, refresh: bool, binding: &str) -> Result<String, CredentialError> {
        {
            let mut state = self.state.lock().map_err(|_| CredentialError::Revoked)?;
            if !state.enabled {
                return Err(CredentialError::Revoked);
            }
            state.active = state
                .active
                .checked_add(1)
                .ok_or(CredentialError::Unavailable)?;
        }
        let _active = Active(Arc::clone(&self));
        let mut bytes = vec![0_u8; 65536];
        let mut written = 0_usize;
        let status = crate::native::during_callback(|| {
            // Host owns context through destroy; this writable bounded buffer
            // and its length output exist only for the duration of the call.
            unsafe {
                match self.callback {
                    CredentialCallbackKind::Legacy(callback) if binding.is_empty() => callback(
                        self.generation,
                        u32::from(refresh),
                        bytes.as_mut_ptr(),
                        bytes.len(),
                        &mut written,
                        self.context as *mut c_void,
                    ),
                    CredentialCallbackKind::Legacy(_) => 2,
                    CredentialCallbackKind::Routed(callback) => callback(
                        self.generation,
                        binding.as_ptr(),
                        binding.len(),
                        u32::from(refresh),
                        bytes.as_mut_ptr(),
                        bytes.len(),
                        &mut written,
                        self.context as *mut c_void,
                    ),
                }
            }
        });
        let result = match status {
            0 if written > 0 && written <= bytes.len() => {
                String::from_utf8(bytes[..written].to_vec()).map_err(|_| CredentialError::Revoked)
            }
            2 => Err(CredentialError::Revoked),
            3 => Err(CredentialError::Canceled),
            _ => Err(CredentialError::Unavailable),
        };
        bytes.fill(0);
        result
    }
    pub(crate) fn disable_and_wait(&self) {
        let Ok(mut state) = self.state.lock() else {
            return;
        };
        state.enabled = false;
        while state.active != 0 {
            let Ok(next) = self.wake.wait(state) else {
                return;
            };
            state = next;
        }
    }
}

pub(crate) struct Provider(pub(crate) Arc<NativeCredentials>, pub(crate) String);
impl MaichatCredentials for Provider {
    fn credential(&self, refresh: bool) -> CredentialFuture<'_> {
        let source = Arc::clone(&self.0);
        let binding = self.1.clone();
        Box::pin(async move {
            tokio::task::spawn_blocking(move || source.call(refresh, &binding))
                .await
                .unwrap_or(Err(CredentialError::Unavailable))
        })
    }
}
