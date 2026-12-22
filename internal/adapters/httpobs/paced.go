package httpobs

// PhasePaced is the extra phase that carries how long a request waited
// because the HTTP adapter bounds the TLS connections it makes at once: the
// generator's own doing, not the target's. It lies within the blocked phase,
// so it is not summed with the others. Only a request that waited reports it:
// the phase's count is how many did.
const PhasePaced = "paced"
