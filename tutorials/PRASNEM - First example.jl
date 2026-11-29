# Tutorial: Assessing adequacy of the ISP with PRASNEM.jl and PRAS

# Goal: Present how to create pras-files using PRASNEM, run simple adequacy assessments, and visualise results


#%% Initialise all dependencies and packages

using PISP
using PRASNEM
using PRAS
using Dates
using Plots
using Measures

#%% ================= Creating a PRAS file with PRASNEM ===============================
# Create PRAS system for the small sample dataset included in this repository (9-11 Feb 2040, ISP scenario 2 "Step Change")
# For full years, first create the datasets with PISP (see README and "PISP - Dataset example.jl") and adjust the paths and dates below
start_dt = DateTime("2040-02-09 00:00:00", dateformat"yyyy-mm-dd HH:MM:SS")
end_dt = DateTime("2040-02-11 23:00:00", dateformat"yyyy-mm-dd HH:MM:SS")
input_folder = joinpath(@__DIR__, "..", "data", "pisp-datasets", "out-ref2017-poe10", "csv")
timeseries_folder = joinpath(input_folder, "schedule-09022040-11022040")
sys = PRASNEM.create_pras_system(start_dt, end_dt, input_folder, timeseries_folder; output_folder="", regions_selected=collect(1:12))

#%% ================= Evaluating adequacy with PRAS ===============================
simspec = SequentialMonteCarlo(samples=100);
resultspecs = (Shortfall(),ShortfallSamples());

println("Running adequacy assessment...")
sf, sfsamples = assess(sys, simspec, resultspecs...)


#%% ================= Analysing the results ===============================
# Note: NEUE (Normalised expected unserved energy) corresponds to the expected USE metric used by AEMO, 
# however PRAS displays parts per million (ppm) instead of % . The reliability standard of 0.002% corresponds to 20 ppm.

println("Results: ")
println(LOLE(sf))
println(EUE(sf))
println(NEUE(sf))

println("NEUE by subregion [%]: ")
println(round.(sum(sf.shortfall_mean,dims=2) ./ sum(sys.regions.load, dims=2) .* 100, digits=4)[:])
println("NEUE by state:")
neue_by_state = PRASNEM.NEUE_area(sys, sf; bus_file_path=joinpath(input_folder, "Bus.csv"));