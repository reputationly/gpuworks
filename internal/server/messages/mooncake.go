package messages

// Mooncake node governance codes (ADR 0067). The module returns these through
// the node stop gate so a node uninstall is refused with an actionable code.
const (
	// ErrorMooncakeNodeProtected: the node (for example the master host) is in
	// the Mooncake protected list and cannot be stopped by this gate.
	ErrorMooncakeNodeProtected = "MOONCAKE_NODE_PROTECTED"
	// ErrorMooncakeDrainRequired: the node still has Mooncake segments or an
	// unfinished recovery; it must be put in maintenance/draining first.
	ErrorMooncakeDrainRequired = "MOONCAKE_DRAIN_REQUIRED"
	// ErrorMooncakeDrainPending: a drain job is still running (or was just
	// started) and its success is the missing precondition.
	ErrorMooncakeDrainPending = "MOONCAKE_DRAIN_PENDING"
	// ErrorMooncakeDrainFailed: the last drain job failed, was canceled, timed
	// out, or the master refused a segment operation. An operator must retry.
	ErrorMooncakeDrainFailed = "MOONCAKE_DRAIN_FAILED"
	// ErrorMooncakeMasterUnavailable: the master could not be reached, so the
	// node's Mooncake state cannot be verified; fail closed.
	ErrorMooncakeMasterUnavailable = "MOONCAKE_MASTER_UNAVAILABLE"
	// ErrorMooncakeNoFailedTask: an operator asked to retry a node whose
	// Mooncake maintenance has no failed drain to retry.
	ErrorMooncakeNoFailedTask = "MOONCAKE_NO_FAILED_TASK"
	// ErrorMooncakeOwnershipUnknown: a pool contains a segment with no
	// unambiguous GPUWorks owner and no explicit foreign declaration. The node
	// is retained until the operator fixes node_segments or foreign_segments.
	ErrorMooncakeOwnershipUnknown = "MOONCAKE_SEGMENT_OWNERSHIP_UNKNOWN"
)
