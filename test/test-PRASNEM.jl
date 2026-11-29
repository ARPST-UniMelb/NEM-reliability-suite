using PRASNEM
using Dates
PRAS = PRASNEM.PRAS

# Uses the small sample dataset included in this repository (9-11 Feb 2040, ISP scenario 2 "Step Change" only)
start_dt          = DateTime("2040-02-09 00:00:00", dateformat"yyyy-mm-dd HH:MM:SS")
end_dt            = DateTime("2040-02-11 23:00:00", dateformat"yyyy-mm-dd HH:MM:SS")
input_folder      = joinpath(@__DIR__, "..", "data", "pisp-datasets", "out-ref2017-poe10", "csv")
output_folder     = joinpath(@__DIR__, "..", "data", "pras-files", "out-ref2017-poe10")
timeseries_folder = joinpath(input_folder, "schedule-09022040-11022040")

# ================================== #
# Creation of system files
# ================================== #
sys_sc2 = PRASNEM.create_pras_file(start_dt, end_dt, input_folder, timeseries_folder; output_folder=output_folder, regions_selected=collect(1:12), scenario = 2)

PRASNEM.run_pras_study(sys_sc2; sample_number=1000)

sf, = PRAS.assess(sys_sc2,PRAS.SequentialMonteCarlo(samples=100),PRAS.Shortfall())
