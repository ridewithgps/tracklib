/*
 * C ABI over tracklib's reader (c_tracklib). Link with -ltracklib_c.
 *
 * Only reading is exposed, and only the per-point position columns a geometry
 * consumer needs. Encrypted sections (privacy zones) are skipped, not
 * decrypted: their points are absent from the result and counted in
 * encrypted_sections, so a caller can tell a gap from a short track.
 */
#ifndef TRACKLIB_C_H
#define TRACKLIB_C_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/* Points of a track, column-major. Each array has len entries; a value the
 * point does not carry (no elevation, no distance, or a point with no
 * position at all) is NaN. */
typedef struct {
    size_t len;
    double *x; /* longitude, degrees */
    double *y; /* latitude, degrees */
    double *e; /* elevation, metres */
    double *d; /* cumulative distance, metres */
    uint32_t encrypted_sections;
} tracklib_points;

/* Decodes the track points of an RWTF v2 file. On success returns 0 and fills
 * *out, which the caller must release with tracklib_points_free. On failure
 * returns non-zero, leaves *out empty, and writes a NUL-terminated message to
 * err (truncated to errlen) when err is not NULL. */
int32_t tracklib_read_points(const uint8_t *data, size_t len, tracklib_points *out,
                             char *err, size_t errlen);

/* Releases the arrays of a tracklib_points filled by tracklib_read_points.
 * Safe to call on a zeroed struct and more than once. */
void tracklib_points_free(tracklib_points *p);

#ifdef __cplusplus
}
#endif

#endif
