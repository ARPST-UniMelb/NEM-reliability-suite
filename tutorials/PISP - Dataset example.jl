using PISP

# Set parameters (see all parameters below)
reference_trace = 4006  # Use 4006 for the reference trace of the ODP
poe             = 10    # Probability of exceedance (POE) for demand
target_years    = [2030,2031,2032,2040,2050]

# Generate PISP datasets for `target_years`, based on the reference trace 4006 (ODP of the 2024 ISP) for 10% POE demand
# Note: requires the original 2024 ISP files (downloaded before June 2026) in `downloadpath` - see the README
PISP.build_ISP24_datasets(
    downloadpath = joinpath(@__DIR__, "..", "data", "pisp-downloads"),
    download_from_AEMO = false,
    poe          = poe,
    reftrace     = reference_trace,
    years        = target_years,
    output_root  = joinpath(@__DIR__, "..", "data", "pisp-datasets"),
    write_csv    = true,
    write_arrow  = true,
    scenarios    = [1,2,3])