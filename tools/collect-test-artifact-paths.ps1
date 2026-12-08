# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements. See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership. The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License. You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied. See the License for the
# specific language governing permissions and limitations
# under the License.

param(
    [Parameter(Mandatory = $true)][string] $Root,
    [string] $NullSeparatedFile
)

$ErrorActionPreference = 'Stop'
$candidates = @()
if (Test-Path -LiteralPath $Root -PathType Container)
{
    $candidates += (Get-Item -LiteralPath $Root).FullName
    foreach ($list in Get-ChildItem -LiteralPath $Root -Filter 'qpid-owned-artifacts-*.paths' -File)
    {
        foreach ($directory in Get-Content -LiteralPath $list.FullName -Encoding UTF8)
        {
            if (Test-Path -LiteralPath $directory -PathType Container)
            {
                $candidates += (Get-Item -LiteralPath $directory).FullName
            }
        }
    }
}

$roots = @()
foreach ($directory in $candidates | Sort-Object -CaseSensitive -Unique | Sort-Object Length)
{
    $nested = $false
    foreach ($parent in $roots)
    {
        $prefix = $parent.TrimEnd([IO.Path]::DirectorySeparatorChar) + [IO.Path]::DirectorySeparatorChar
        $comparison = if ([IO.Path]::DirectorySeparatorChar -eq '\')
        {
            [StringComparison]::OrdinalIgnoreCase
        }
        else
        {
            [StringComparison]::Ordinal
        }
        if ($directory.Equals($parent, $comparison) -or $directory.StartsWith($prefix, $comparison))
        {
            $nested = $true
            break
        }
    }
    if (!$nested)
    {
        $roots += $directory
    }
}

if ($NullSeparatedFile)
{
    $text = if ($roots.Count) { ($roots -join "`0") + "`0" } else { '' }
    [IO.File]::WriteAllText($NullSeparatedFile, $text, (New-Object Text.UTF8Encoding($false)))
}
else
{
    $roots
}
