// See combined_map.c. radar/combined_native.py repeats these declarations.
#ifndef COMBINED_MAP_H
#define COMBINED_MAP_H

#include <stdint.h>

#define MAP_CLASSES 14

typedef struct {            // the cells, nearest to the receiver first
    int n;
    const float *km;        // from the receiver
    const double *x, *y;
} map_cells_t;

typedef struct {            // a radar's place, per cell
    const uint16_t *bin;    // distance class * 360 + degree from it
    const float *km;
} map_site_t;

typedef struct {            // a direction from a radar
    int site, turned;       // turned: the quarter of a degree in the table for 0 degrees
    const float *by_quarter;
    float share;
} map_pointing_t;

typedef struct { int site; float km, share; } map_path_t;
typedef struct { double x, y, xx, xy, yy, wrong, peak; } map_track_t;
typedef struct { int site; double period_us, epoch_us, offset_deg; } map_asker_t;

typedef struct {
    double reach, asker_reach, height_km;
    int paths;
    const map_path_t *path;
    const map_pointing_t *pointing;       // those of each table, then those of each direction from one of several
    int tables;
    const int *table_counts;
    int eithers;
    const int *either_counts;
    const map_track_t *track;             // or NULL
    int askers, times;
    const map_asker_t *asker;
    const double *cluster_us;
    double since_us, until_us;
} map_known_t;

typedef struct {
    double wrong, path_peak, path_usual, known, clear_lead, rival_km;
    double half_deg, late_deg, asks, hits;
    int first_cells;
} map_rules_t;

typedef struct {
    int cell;
    double lead;
    double *scores;         // per asker, at the best cell
    int16_t *whose;         // per cluster: its asker, or -1
} map_best_t;

// 1, or 0 if there was no memory.
int combined_map(const map_cells_t *cells, const map_site_t *sites, const map_known_t *known, const map_rules_t *rules,
                 map_best_t *best);

#endif
