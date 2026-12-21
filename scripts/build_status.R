# Summarise the last build and fail loudly when something went wrong.
#
# dcf::dcf_build() catches each ingest's error, records it in that state's
# process.json, and carries on, so a broken parser or a failed download has
# never failed CI. This script reads every data/<ST>/process.json after a
# build, writes data/BUILD_STATUS.md, and exits non-zero if any ingest ended
# with success = false, any fetch recorded in fetch_state ended "failed"
# with no file on disk to fall back on, or a state's raw/ files no longer match
# the raw_state its last parse recorded (UNPARSED; see raw_changes() below).
#
# Usage, from the repo root:  Rscript scripts/build_status.R [--out=path]

args <- commandArgs(trailingOnly = TRUE)
out_md <- sub("^--out=", "", grep("^--out=", args, value = TRUE))
if (!length(out_md)) out_md <- "data/BUILD_STATUS.md"

state_dirs <- list.dirs("data", recursive = FALSE, full.names = FALSE)
state_dirs <- state_dirs[grepl("^[A-Z]{2}$", state_dirs)]

count_rows <- function(path) {
  if (!file.exists(path)) return(NA_integer_)
  con <- gzfile(path, "r")
  on.exit(close(con))
  n <- 0L
  repeat {
    chunk <- readLines(con, n = 10000L, warn = FALSE)
    if (!length(chunk)) break
    n <- n + length(chunk)
  }
  max(n - 1L, 0L)
}

latest_year <- function(path) {
  if (!file.exists(path)) return(NA_integer_)
  con <- gzfile(path, "r")
  on.exit(close(con))
  hdr <- strsplit(readLines(con, n = 1L, warn = FALSE), ",", fixed = TRUE)[[1]]
  i <- match("time", gsub('"', "", hdr))
  if (is.na(i)) return(NA_integer_)
  yrs <- integer()
  repeat {
    chunk <- readLines(con, n = 20000L, warn = FALSE)
    if (!length(chunk)) break
    v <- vapply(strsplit(chunk, ",", fixed = TRUE), function(x) if (length(x) >= i) x[i] else "", "")
    yrs <- c(yrs, suppressWarnings(as.integer(substr(gsub('"', "", v), 1, 4))))
  }
  if (all(is.na(yrs))) NA_integer_ else max(yrs, na.rm = TRUE)
}

# raw/ files that differ from the raw_state the last successful parse recorded.
#
# dcf::dcf_process() saves a script's last_run and last_status only when the
# script changed raw_state. An ingest that fetches a new file and then errors
# before recording the new raw_state therefore leaves no trace: last_status
# keeps the previous success and this table said "ok". NY sat like that from
# 2026-10-03 to 2026-12-21, re-downloading its 2025-26 data every night and
# failing to parse it. A raw/ file whose md5 no longer matches raw_state, or
# a file raw_state_md5() would now hash that the last parse did not, is that
# signature.
#
# This mirrors resources/fetch.R's raw_state_md5(): md5 of every file under
# raw/, without Excel lock files, filtered by the `pattern` an ingest passes
# it. States that record their own raw_state shape (keys other than raw/...,
# e.g. ND's `hash`) are not checked. Run it where the files have the bytes
# CI hashed: a Windows checkout with core.autocrlf converts line endings and
# reports every text file as changed.
raw_changes <- function(dir, raw_state, ingest_file) {
  keys <- names(raw_state)
  keys <- keys[startsWith(keys, "raw/")]
  if (!length(keys)) return(character())
  recorded <- vapply(raw_state[keys], function(v) as.character(unlist(v))[1], "")
  now <- unname(tools::md5sum(file.path(dir, keys)))  # NA when the file is gone
  changed <- keys[is.na(now) | now != recorded]

  src <- if (file.exists(ingest_file)) readLines(ingest_file, warn = FALSE) else character()
  added <- character()
  if (any(grepl("raw_state_md5(", src, fixed = TRUE))) {
    m <- regmatches(src, regexec('raw_state_md5\\(\\s*pattern\\s*=\\s*"([^"]+)"', src))
    pat <- unlist(lapply(m, function(x) if (length(x) == 2L) x[2] else NULL))
    on_disk <- list.files(file.path(dir, "raw"), pattern = if (length(pat)) pat[1] else NULL,
                          recursive = TRUE)
    # Not basename(): on Windows it tilde-expands "~$x.xlsx" into a home path.
    on_disk <- on_disk[!grepl("^~\\$", sub(".*/", "", on_disk))]
    added <- setdiff(file.path("raw", on_disk), keys)
  }
  c(changed, added)
}

rows <- list()
failed <- character()
for (st in state_dirs) {
  dir <- file.path("data", st)
  p <- tryCatch(jsonlite::read_json(file.path(dir, "process.json")), error = function(e) NULL)
  script <- if (!is.null(p) && length(p$scripts)) p$scripts[[1]] else list()
  ok <- isTRUE(script$last_status$success)
  last_run <- script$last_run %||% ""
  log <- script$last_status$log
  err <- if (!ok && length(log)) tail(unlist(log), 1) else ""

  fs <- p$fetch_state
  fetch_txt <- ""
  fetch_bad <- FALSE
  if (length(fs)) {
    st_tab <- table(vapply(fs, function(r) r$status %||% "?", ""))
    fetch_txt <- paste(sprintf("%d %s", as.integer(st_tab), names(st_tab)), collapse = ", ")
    for (d in names(fs)) {
      if (identical(fs[[d]]$status, "failed") && !file.exists(file.path(dir, d))) fetch_bad <- TRUE
    }
  }

  data_path <- file.path(dir, "standard", "data.csv.gz")
  has_ingest <- file.exists(file.path(dir, "ingest.R")) &&
    length(grep("^\\s*[^#[:space:]]", readLines(file.path(dir, "ingest.R"), warn = FALSE))) > 0
  n <- count_rows(data_path)
  yr <- latest_year(data_path)

  unparsed <- if (has_ingest && length(p$raw_state)) {
    raw_changes(dir, p$raw_state, file.path(dir, "ingest.R"))
  } else character()
  raw_stale <- ok && length(unparsed) > 0
  if (raw_stale) {
    err <- sprintf("raw/ changed since the last recorded parse (%d file(s), e.g. %s); the ingest probably failed without being recorded",
                   length(unparsed), paste(utils::head(sub("^raw/", "", unparsed), 2), collapse = "; "))
  }

  state_ok <- ok && !fetch_bad && !raw_stale
  if (!state_ok) failed <- c(failed, st)
  rows[[length(rows) + 1L]] <- data.frame(
    state = st,
    ingest = if (!has_ingest) "stub" else if (!ok) "FAILED" else if (raw_stale) "UNPARSED" else "ok",
    last_run = last_run,
    fetches = if (fetch_bad) paste(fetch_txt, "(no fallback file)") else fetch_txt,
    rows = ifelse(is.na(n), "", format(n, big.mark = ",")),
    latest_year = ifelse(is.na(yr), "", as.character(yr)),
    error = gsub("|", "\\|", substr(err, 1, 160), fixed = TRUE),
    stringsAsFactors = FALSE
  )
}
`%||%` <- function(a, b) if (is.null(a)) b else a

df <- do.call(rbind, rows)
lines <- c(
  "# Build status",
  "",
  sprintf("Written %s UTC by `scripts/build_status.R` after `dcf::dcf_build()`. Do not edit by hand.",
          format(Sys.time(), "%Y-%m-%d %H:%M", tz = "UTC")),
  "",
  "| State | Ingest | Last run | Fetches | Rows | Latest year | Error |",
  "|---|---|---|---|---|---|---|",
  sprintf("| %s | %s | %s | %s | %s | %s | %s |", df$state, df$ingest, df$last_run,
          df$fetches, df$rows, df$latest_year, df$error)
)
writeLines(lines, out_md)

message(sprintf("build_status: %d state(s), %d failed: %s", nrow(df), length(failed),
                paste(failed, collapse = " ")))
if (length(failed)) quit(status = 1L)
quit(status = 0L)
