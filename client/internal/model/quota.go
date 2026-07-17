package model

import "errors"

// ErrQuotaExceeded reports that a folder's current data alone exceeds its quota.
var ErrQuotaExceeded = errors.New("model: folder quota exceeded")
