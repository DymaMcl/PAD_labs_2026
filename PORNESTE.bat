@echo off
chcp 65001 >nul
title Panou de control PAD - Dumitru Micleusanu
cd /d "%~dp0interfata_rust"

where cargo >nul 2>nul
if errorlevel 1 goto norust
where go >nul 2>nul
if errorlevel 1 goto nogo

echo.
echo   Pornesc panoul de control PAD...
echo   Prima pornire compileaza programul Rust si dureaza putin.
echo   Browserul se deschide singur la http://localhost:8080/
echo   Pentru oprire inchide aceasta fereastra sau apasa Ctrl+C.
echo.
cargo run --release
echo.
pause
exit /b 0

:norust
echo.
echo   Rust nu este instalat sau nu este in PATH.
echo   Instaleaza-l de pe https://rustup.rs si apoi porneste din nou acest fisier.
echo.
pause
exit /b 1

:nogo
echo.
echo   Go nu este instalat sau nu este in PATH.
echo   Instaleaza Go 1.22+ de pe https://go.dev/dl/ si apoi porneste din nou acest fisier.
echo.
pause
exit /b 1
