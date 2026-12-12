/// Describes whether the client's current evaluation snapshot is still loading
/// or ready for steady-state reads.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum LoadingStatus {
    /// No initialize or update call has started yet.
    #[default]
    Uninitialized,
    /// An initialize or user update is in flight.
    Loading,
    /// The latest initialize or user update has reached a terminal state.
    Ready,
}
