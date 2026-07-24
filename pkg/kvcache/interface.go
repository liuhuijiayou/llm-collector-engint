package kvcache

// General interface. Avoid using the general interface whenever possible;
// follow read/write separation and use smaller, capability-specific interfaces instead.
type Interface interface {
}

// Write interface
type Writer interface {
}

// Reader interface
type Reader interface {
}
