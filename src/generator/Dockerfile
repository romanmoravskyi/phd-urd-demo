# demo: container image of the reading generator; new file, the project itself is copied from the aging-study code.
# demo: the build context is src/ (not src/generator), because the generator references src/contracts.
FROM mcr.microsoft.com/dotnet/sdk:10.0.201 AS build
WORKDIR /src
COPY contracts/Contracts.csproj contracts/
COPY generator/PhD.ProvAging.LoadDriver.csproj generator/
RUN dotnet restore generator/PhD.ProvAging.LoadDriver.csproj
COPY contracts/ contracts/
COPY generator/ generator/
RUN dotnet publish generator/PhD.ProvAging.LoadDriver.csproj -c Release -o /app --no-restore

FROM mcr.microsoft.com/dotnet/runtime:10.0.5
WORKDIR /app
COPY --from=build /app ./
ENTRYPOINT ["dotnet", "PhD.ProvAging.LoadDriver.dll"]
