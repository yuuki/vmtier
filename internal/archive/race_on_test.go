//go:build race

package archive

// raceDetector reports whether the tests run under the race detector, where
// a simulated run on the S3 endpoint takes ten times as long.
const raceDetector = true
