if not defined in_subprocess (cmd /k set in_subprocess=y ^& %0 %*) & exit 
nim cc ServerCode.nim
start "1" ServerCode.exe 8545
start "2" ServerCode.exe 8546
start "3" ServerCode.exe 8547	 