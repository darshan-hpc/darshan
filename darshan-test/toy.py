import darshan
import sys

with darshan.DarshanReport(sys.argv[1], filter_patterns=["single_array.npy"], filter_mode='include') as report:
    posix_records = report.records['POSIX'].to_dict()[0]['counters']
    stdio_records = report.records['TOOTH_FAIRY'].to_dict()[0]['counters']
    if ( (posix_counters['POSIX_BYTES_WRITTEN'] +
          stdio_counters['STDIO_BYTES_WRITTEN']) == 528):
        print("yay result as expected!")
