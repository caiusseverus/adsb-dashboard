// The map of radar/aircraft_combined.py: how well each cell fits what is known of an aircraft, and the best one.
// The Python there is the reference and says what each part means; this does the same sums in one call, without
// Python's lock. Called through radar/combined_native.py, whose declarations must match combined_map.h.
#include "combined_map.h"

#include <math.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>

#define DEGREES 360
#define QUARTERS 1440
#define BINS (MAP_CLASSES * DEGREES)
#define LOST 1e-8f      // a share this small of a float does not change it
#define FAR_OFF 7.0f    // in usual misses: what is added from here on is below a float's last digit

// Python's // and % for whole numbers.
static long floor_div(long a, long b) { return a / b - (a % b < 0); }
static long floor_mod(long a, long b) { return a % b < 0 ? a % b + b : a % b; }

// A cell's value from a table, or the other where the radar is too far. It reads both: which cells are near changes
// from one to the next, and a processor that guesses wrong loses more.
static inline float within(const map_site_t *site, int i, const float *table, float reach, float other) {
    float near = table[site->bin[i]];
    return site->km[i] < reach ? near : other;
}

static void add_pointing(float *table, const map_pointing_t *p) {
    for (int c = 0; c < MAP_CLASSES; c++) {
        const float *row = p->by_quarter + c * QUARTERS;
        int q = p->turned;
        for (int d = 0; d < DEGREES; d++) {
            table[c * DEGREES + d] += row[q] * p->share;
            q += 4;
            if (q >= QUARTERS) q -= QUARTERS;
        }
    }
}

static void add_path(float *score, int n, const float *from_receiver, const map_site_t *site, const map_path_t *p,
                     const map_rules_t *k, float height) {
    const float wrong = (float)k->wrong, peak = (float)k->path_peak, usual = (float)k->path_usual;
    const float none = logf(wrong) * p->share, high = height * height;
    for (int i = 0; i < n; i++) {
        float out = site->km[i], back = from_receiver[i];
        float miss = (sqrtf(out * out + high) + sqrtf(back * back + high) - p->km) / usual;
        score[i] += fabsf(miss) > FAR_OFF ? none : logf(wrong + peak * expf(-0.5f * miss * miss)) * p->share;
    }
}

static void add_table(float *score, int n, const map_site_t *site, const float *table, float reach) {
    float least = table[0];
    for (int i = 1; i < BINS; i++) least = table[i] < least ? table[i] : least;
    for (int i = 0; i < n; i++) score[i] += within(site, i, table, reach, least);
}

// A direction that may be from any of several radars.
static void add_either(float *score, int n, const map_site_t *sites, const map_pointing_t *p, int count, float known,
                       float reach, float *tables) {
    memset(tables, 0, sizeof(float) * BINS * count);
    for (int j = 0; j < count; j++) add_pointing(tables + j * BINS, p + j);
    const float weight = (float)(known / sqrt(count)), rest = (float)(1 - known), none = logf(rest);
    for (int i = 0; i < n; i++) {
        float one = 0;
        for (int j = 0; j < count; j++) one += within(sites + p[j].site, i, tables + j * BINS, reach, 0);
        one *= weight;
        score[i] += one < LOST * rest ? none : logf(rest + one);
    }
}

static void add_track(float *score, int n, const double *x, const double *y, const map_track_t *t) {
    const double none = log(t->wrong);
    for (int i = 0; i < n; i++) {
        double dx = x[i] - t->x, dy = y[i] - t->y;
        double q = dx * (t->xx * dx + t->xy * dy) + dy * (t->xy * dx + t->yy * dy);
        score[i] = (float)(score[i] + (q > 80 ? none : log(t->wrong + t->peak * exp(-0.5 * q))));
    }
}

// -- the radars that may have asked (Asking in radar/aircraft_clusters.py)

typedef struct {
    int radars, times, most_turns;
    uint64_t *turns;     // per radar and degree: the beam's passes
    uint64_t *hits;      // and those a cluster came with
    uint8_t *on;         // per radar, degree and cluster: 1 + the turn it came with, or 0
    double *alone;       // per radar and degree
    double *by_turns;    // per radar, turns with a cluster, and turns
    const map_asker_t *asker;
    const map_site_t *sites;
    float reach;
    int *order;          // from here on: for one place at a time
    double *scores;
    int16_t *whose;
} asking_t;

static double by_turns(const asking_t *a, int radar, uint64_t hits, uint64_t turns) {
    int side = a->most_turns + 1;
    return a->by_turns[(radar * side + __builtin_popcountll(hits)) * side + __builtin_popcountll(turns)];
}

static int prepare(asking_t *a, const double *times, double since, double until, const map_rules_t *k) {
    const int nr = a->radars, nt = a->times;
    const long reach = (long)ceil(k->half_deg);
    a->turns = malloc(sizeof(uint64_t) * nr * DEGREES);
    a->on = calloc((size_t)nr * DEGREES, nt);
    a->hits = calloc((size_t)nr * DEGREES, sizeof(uint64_t));
    a->alone = calloc((size_t)nr * DEGREES, sizeof(double));
    a->order = malloc(sizeof(int) * nr);
    a->scores = malloc(sizeof(double) * nr);
    a->whose = malloc(sizeof(int16_t) * nt);
    if (!a->turns || !a->on || !a->hits || !a->alone || !a->order || !a->scores || !a->whose) return 0;
    a->most_turns = 0;
    for (int r = 0; r < nr; r++) {
        const map_asker_t *b = a->asker + r;
        double first = b->offset_deg + 360 * (since - b->epoch_us) / b->period_us;
        double last = b->offset_deg + 360 * (until - b->epoch_us) / b->period_us;
        long before[DEGREES];
        for (int d = 0; d < DEGREES; d++) {
            before[d] = (long)floor((first - d) / 360);
            long passes = (long)floor((last - d) / 360) - before[d];
            a->turns[r * DEGREES + d] = passes > 62 ? ~UINT64_C(1) : (UINT64_C(2) << passes) - 2;
        }
        for (int t = 0; t < nt; t++) {
            double pointed = b->offset_deg + 360 * (times[t] - b->epoch_us) / b->period_us + k->late_deg;
            long middle = (long)rint(pointed);
            for (long degree = middle - reach; degree <= middle + reach; degree++) {
                if (fabs(degree - pointed) > k->half_deg) continue;
                long d = floor_mod(degree, DEGREES);
                long turn = floor_div(degree, DEGREES) - before[d];
                if (turn < 0 || turn > 63) continue;
                a->on[((size_t)r * DEGREES + d) * nt + t] = (uint8_t)(turn + 1);
                a->hits[r * DEGREES + d] |= UINT64_C(1) << turn;
            }
        }
        for (int d = 0; d < DEGREES; d++) {
            int count = __builtin_popcountll(a->turns[r * DEGREES + d] | a->hits[r * DEGREES + d]);
            if (count > a->most_turns) a->most_turns = count;
        }
    }
    const int side = a->most_turns + 1;
    a->by_turns = calloc((size_t)nr * side * side, sizeof(double));
    if (!a->by_turns) return 0;
    for (int r = 0; r < nr; r++) {
        double chance = 1 - exp(-nt / (until - since) * a->asker[r].period_us * 2 * k->half_deg / 360);
        chance = chance < 0.01 ? 0.01 : chance > 0.95 ? 0.95 : chance;
        double hit = log(k->hits / chance), miss = log((1 - k->hits) / (1 - chance));
        for (int h = 0; h < side; h++)
            for (int t = h > 1 ? h : 1; t < side; t++)
                a->by_turns[(r * side + h) * side + t] = log(1 - k->asks + k->asks * exp(h * hit + (t - h) * miss));
        if (!(chance < k->hits)) continue;
        for (int d = 0; d < DEGREES; d++) {
            uint64_t hits = a->hits[r * DEGREES + d];
            a->alone[r * DEGREES + d] = by_turns(a, r, hits, a->turns[r * DEGREES + d] | hits);
        }
    }
    return 1;
}

static void forget(asking_t *a) {
    free(a->turns); free(a->on); free(a->hits); free(a->alone); free(a->by_turns); free(a->order); free(a->scores); free(a->whose);
}

// Asking.together() for one cell: the radars' scores, each cluster counted for one of them. Fills scores and whose.
static double together(asking_t *a, int cell) {
    const int nt = a->times;
    int fitting = 0;
    for (int t = 0; t < nt; t++) a->whose[t] = -1;
    for (int r = 0; r < a->radars; r++) {
        const map_site_t *site = a->sites + a->asker[r].site;
        double s = site->km[cell] < a->reach ? a->alone[r * DEGREES + site->bin[cell] % DEGREES] : 0.0;
        a->scores[r] = s;
        if (!(s > 0)) continue;
        int at = fitting++;    // best first; of equals the first listed
        for (; at > 0 && a->scores[a->order[at - 1]] < s; at--) a->order[at] = a->order[at - 1];
        a->order[at] = r;
    }
    for (int i = 0; i < fitting; i++) {
        const int r = a->order[i], d = a->sites[a->asker[r].site].bin[cell] % DEGREES;
        const uint8_t *on = a->on + ((size_t)r * DEGREES + d) * nt;
        uint64_t hits = 0, any = a->hits[r * DEGREES + d];
        for (int t = 0; t < nt; t++)
            if (on[t] && a->whose[t] < 0) hits |= UINT64_C(1) << (on[t] - 1);
        double s = by_turns(a, r, hits, (a->turns[r * DEGREES + d] | any) & ~(any & ~hits));
        a->scores[r] = s;
        if (s > 0)
            for (int t = 0; t < nt; t++)
                if (on[t] && a->whose[t] < 0) a->whose[t] = (int16_t)r;
    }
    double sum = 0;
    for (int r = 0; r < a->radars; r++) sum += a->scores[r];
    return sum;
}

// The least of the `keep` highest values: the first to be looked at. heap: room for that many.
static float among_highest(const float *value, int n, int keep, float *heap) {
    int size = 0;
    for (int i = 0; i < n; i++) {
        float v = value[i];
        int at;
        if (size < keep) {
            for (at = size++; at > 0 && heap[(at - 1) / 2] > v; at = (at - 1) / 2) heap[at] = heap[(at - 1) / 2];
        } else {
            if (v <= heap[0]) continue;
            for (at = 0;;) {
                int child = 2 * at + 1;
                if (child >= size) break;
                if (child + 1 < size && heap[child + 1] < heap[child]) child++;
                if (heap[child] >= v) break;
                heap[at] = heap[child];
                at = child;
            }
        }
        heap[at] = v;
    }
    return heap[0];
}

// The score with what the clusters say, for the cells that could lead or come near; the others get none.
static int add_asking(float *score, int n, asking_t *a, const map_rules_t *k) {
    float *most = malloc(sizeof(float) * n), *heap = malloc(sizeof(float) * k->first_cells);
    if (!most || !heap) { free(most); free(heap); return 0; }
    memcpy(most, score, sizeof(float) * n);
    for (int r = 0; r < a->radars; r++) {
        const map_site_t *site = a->sites + a->asker[r].site;
        float alone[DEGREES], table[BINS];
        for (int d = 0; d < DEGREES; d++) alone[d] = (float)a->alone[r * DEGREES + d];
        for (int c = 0; c < MAP_CLASSES; c++) memcpy(table + c * DEGREES, alone, sizeof alone);
        for (int i = 0; i < n; i++) most[i] += within(site, i, table, a->reach, 0);
    }
    float first = among_highest(most, n, k->first_cells, heap), best = -INFINITY;
    int looked = 0;
    for (int i = 0; i < n && looked < k->first_cells; i++) {
        if (most[i] < first) continue;
        float s = (float)(score[i] + together(a, i));
        if (s > best) best = s;
        score[i] = s;
        most[i] = NAN;    // done
        looked++;
    }
    for (int i = 0; i < n; i++) {
        if (isnan(most[i])) continue;
        if (most[i] > best - (float)k->clear_lead) {
            score[i] = (float)(score[i] + together(a, i));
            if (score[i] > best) best = score[i];
        } else {
            score[i] = -INFINITY;
        }
    }
    free(most); free(heap);
    return 1;
}

// The cell with the highest score, and its lead over all that are further off than rival_km. Far away many cells
// score the same: the middle one.
static int leading(const float *score, int n, const double *x, const double *y, double rival_km, double *lead) {
    float best = -INFINITY, other = -INFINITY;
    double sum_x = 0, sum_y = 0, nearest = INFINITY;
    int same = 0, cell = 0, others = 0;
    for (int i = 0; i < n; i++) if (score[i] > best) best = score[i];
    for (int i = 0; i < n; i++) if (score[i] == best) { sum_x += x[i]; sum_y += y[i]; same++; }
    for (int i = 0; i < n; i++) {
        if (score[i] != best) continue;
        double off = hypot(x[i] - sum_x / same, y[i] - sum_y / same);
        if (off < nearest) { nearest = off; cell = i; }
    }
    for (int i = 0; i < n; i++) {
        double dx = x[i] - x[cell], dy = y[i] - y[cell];
        if (dx * dx + dy * dy <= rival_km * rival_km) continue;
        others++;
        if (score[i] > other) other = score[i];
    }
    *lead = others ? (double)(best - other) : 0.0;
    return cell;
}

int combined_map(const map_cells_t *cells, const map_site_t *sites, const map_known_t *m, const map_rules_t *k,
                 map_best_t *best) {
    const int n = cells->n;
    int ok = 0, room = 1;
    for (int i = 0; i < m->eithers; i++) if (m->either_counts[i] > room) room = m->either_counts[i];
    float *score = calloc(n, sizeof(float)), *tables = malloc(sizeof(float) * BINS * room);
    asking_t a = {.radars = m->askers, .times = m->times, .asker = m->asker, .sites = sites, .reach = (float)m->asker_reach};
    if (!score || !tables) goto done;

    const float reach = (float)m->reach;
    for (int i = 0; i < m->paths; i++)
        add_path(score, n, cells->km, sites + m->path[i].site, m->path + i, k, (float)m->height_km);
    const map_pointing_t *p = m->pointing;
    for (int i = 0; i < m->tables; i++) {
        memset(tables, 0, sizeof(float) * BINS);
        for (int j = 0; j < m->table_counts[i]; j++) add_pointing(tables, p + j);
        add_table(score, n, sites + p->site, tables, reach);
        p += m->table_counts[i];
    }
    for (int i = 0; i < m->eithers; i++) {
        add_either(score, n, sites, p, m->either_counts[i], (float)k->known, reach, tables);
        p += m->either_counts[i];
    }
    if (m->track) add_track(score, n, cells->x, cells->y, m->track);
    if (a.radars) {
        if (!prepare(&a, m->cluster_us, m->since_us, m->until_us, k) || !add_asking(score, n, &a, k)) goto done;
    }
    best->cell = leading(score, n, cells->x, cells->y, k->rival_km, &best->lead);
    if (a.radars) {
        together(&a, best->cell);
        memcpy(best->scores, a.scores, sizeof(double) * a.radars);
        memcpy(best->whose, a.whose, sizeof(int16_t) * a.times);
    }
    ok = 1;
done:
    forget(&a);
    free(score); free(tables);
    return ok;
}
