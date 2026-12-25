<?php

declare(strict_types=1);

namespace Zing\Flysystem\Tos\Tests;

use League\Flysystem\Visibility;
use Tos\Model\Enum;
use Tos\Model\GetObjectACLOutput;
use Tos\Model\Grant;
use Tos\Model\Grantee;
use Zing\Flysystem\Tos\PortableVisibilityConverter;

/**
 * @internal
 */
final class PortableVisibilityConverterTest extends TestCase
{
    private PortableVisibilityConverter $converter;

    protected function setUp(): void
    {
        parent::setUp();

        $this->converter = new PortableVisibilityConverter();
    }

    public function testAuthenticatedUsersReadIsNotPublic(): void
    {
        $output = $this->createAclOutput([
            new Grant(new Grantee('', '', Enum::CannedAuthenticatedUsers), Enum::PermissionRead),
        ]);

        $this->assertSame(Visibility::PRIVATE, $this->converter->aclToVisibility($output));
    }

    public function testAllUsersReadIsPublic(): void
    {
        $output = $this->createAclOutput([
            new Grant(new Grantee('', '', Enum::CannedAllUsers), Enum::PermissionRead),
        ]);

        $this->assertSame(Visibility::PUBLIC, $this->converter->aclToVisibility($output));
    }

    public function testAllUsersReadIsPublicAlongsideAuthenticatedUsers(): void
    {
        $output = $this->createAclOutput([
            new Grant(new Grantee('', '', Enum::CannedAuthenticatedUsers), Enum::PermissionRead),
            new Grant(new Grantee('', '', Enum::CannedAllUsers), Enum::PermissionRead),
        ]);

        $this->assertSame(Visibility::PUBLIC, $this->converter->aclToVisibility($output));
    }

    /**
     * @param array<int, \Tos\Model\Grant> $grants
     */
    private function createAclOutput(array $grants): GetObjectACLOutput
    {
        $output = \Mockery::mock(GetObjectACLOutput::class);
        $output->shouldReceive('getGrants')
            ->once()
            ->andReturn($grants);

        return $output;
    }
}
