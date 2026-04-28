if not defined in_subprocess (cmd /k set in_subprocess=y ^& %0 %*) & exit 
start "1" ServerCode.exe 8545